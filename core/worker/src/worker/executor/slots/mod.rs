//! Slots: the children that run tasks, the budget of each class, and the
//! end of each attempt.
//!
//! - [`dispatch`]: the claimed task the executor takes, and [`AttemptEnd`],
//!   the one closed type for how an attempt ended.
//! - [`route`]: the claim plan and the route of each claimed row.
//! - [`budgets`]: the capacity in service of each budget.
//! - [`board`]: every slot of the worker, of every kind: the one view of
//!   the restart rules, the pool failure and the stop.
//! - [`pool`] and [`isolated`]: the isolated children and their slots.
//! - [`on_demand`]: the seat of the isolated child that a worker with shared
//!   children only starts while work waits for one.
//! - [`shared`] and the shared slot task: the shared children of one kind,
//!   with the child of a slot that drains beside its replacement.
//! - `in_process`: the slots of a test runtime, whose children live in its
//!   own process.
//! - [`defects`]: slot defects, and the pool failure after repeated ones.
//! - [`start`]: the wait for the first generation, and the memory baseline
//!   guard of each kind of child.
//! - [`outcome`]: the hand-off of each end to the existing outcome writers.
//! - [`child_exit`]: the one report of a child that exited with seat
//!   occupants, which the worker settles once for all of them.
//! - `unseen_exit`: the occupants of a lost child whose exit was not seen:
//!   they wait for the exit, at the latest until its seat lease ended.
//! - [`shared_stop`] and [`seat_runs`]: the rules of shared children: the
//!   stop report of each run, the named cause of a kill and the deadline
//!   state of each run at it, the backstops, placement and recycle.
//! - [`reception_hold`]: the hold of a due backstop for the frames that the
//!   child is writing.

pub mod attempt_begin;
pub mod board;
pub(crate) mod booting;
pub mod budgets;
pub mod child_exit;
pub mod defects;
pub mod dispatch;
mod first_bound;
mod hold_record;
mod idle_deaths;
pub mod in_process;
pub mod isolated;
mod isolated_wake_up;
pub mod on_demand;
pub mod outcome;
pub mod pool;
pub mod reception_hold;
pub mod replacement;
pub mod route;
pub mod seat_runs;
pub mod shared;
mod shared_slot;
pub mod shared_stop;
mod shared_wake_up;
pub mod start;
mod unseen_exit;
pub mod wake_up_end;

#[cfg(any(test, feature = "test-support"))]
pub(crate) use isolated_wake_up::WAKE_UP_REPORT_MARGIN;

#[cfg(test)]
mod attempt_points_tests;
#[cfg(test)]
mod boot_tests;
#[cfg(test)]
mod cancel_policy_tests;
#[cfg(test)]
mod cancel_tests;
#[cfg(test)]
mod child_rss_tests;
#[cfg(test)]
mod claim_lost_stop_tests;
#[cfg(test)]
mod claim_plan_tests;
#[cfg(test)]
mod end_hold_tests;
#[cfg(any(test, feature = "test-support"))]
mod end_path_clock_seen;
#[cfg(test)]
mod end_progress_tests;
#[cfg(test)]
mod exit_not_seen_tests;
#[cfg(test)]
mod held_dispatch_tests;
#[cfg(any(test, feature = "test-support"))]
mod held_exits;
#[cfg(test)]
mod held_result_copy_tests;
#[cfg(test)]
mod isolated_end_path_tests;
#[cfg(test)]
mod isolated_run_tests;
#[cfg(test)]
mod isolated_stop_tests;
#[cfg(test)]
mod isolated_timeout_tests;
#[cfg(test)]
mod isolated_verdict_tests;
#[cfg(test)]
mod outcome_tests;
#[cfg(all(test, target_os = "linux"))]
mod placement_tests;
#[cfg(test)]
mod placement_watch_tests;
#[cfg(test)]
mod ready_wake_tests;
#[cfg(test)]
mod report_tests;
#[cfg(test)]
mod run_lease_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod scripted;
#[cfg(test)]
mod settle_tests;
#[cfg(test)]
mod shared_async_end_tests;
#[cfg(test)]
mod shared_async_tests;
#[cfg(test)]
mod shared_pool_tests;
#[cfg(test)]
mod shared_rules_tests;
#[cfg(test)]
mod shared_thread_tests;
#[cfg(test)]
mod slot_defect_tests;
#[cfg(test)]
mod slot_points_tests;
#[cfg(test)]
mod start_tests;
#[cfg(test)]
mod stop_and_loss_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod timeout_order_tests;
#[cfg(test)]
mod worker_children_tests;

use crate::worker::executor::protocol::RunWorkflow;
pub use attempt_begin::{
    AttemptBegin, AttemptBeginFuture, AttemptBeginOnReady, AttemptConfirmationRun,
};
#[cfg(any(test, feature = "test-support"))]
pub use board::ChildRss;
#[cfg(any(test, feature = "test-support"))]
pub use board::{ChildBaseline, PoolHealth, ReadyChild, StartEnd};
pub use board::{ChildLayout, DownState, PoolBoard, SlotPhase, WaitWithoutChild};
#[cfg(any(test, feature = "test-support"))]
pub use board::{DrainingChild, PoolFailure, SlotChildren};
#[cfg(any(test, feature = "test-support"))]
pub use budgets::{isolated_capacity, shared_capacity, BudgetCapacity, SlotService};
#[cfg(any(test, feature = "test-support"))]
pub use budgets::{ClaimClasses, DrainingSeats};
pub use budgets::{FreeCapacity, PoolService, SharedSlotService};
pub use child_exit::{
    BlockedLoopCause, ChildExitReport, ChildExitShare, ExitDecision, SettledChildExit,
    WakeUpExitShare, WakeUpSettlement,
};
pub use dispatch::TimeoutSeen;
pub use dispatch::{
    AttemptEnd, AttemptLog, Claimed, ClaimedTask, NotRunCause, RetryFacts, Settlement,
};
#[cfg(any(test, feature = "test-support"))]
pub use dispatch::{CancelEnd, TimeoutCancel};
#[cfg(any(test, feature = "test-support"))]
pub use dispatch::{CancelledEnd, ReportedEnd, RetryPlacement};
pub use dispatch::{TerminalState, WrittenEnd};
pub use outcome::{OutcomeWriter, STOPPED_AT_STOP_REQUEST_CODE};
use perennial_core_model::core::child_start::MemoryLimit;
use perennial_core_model::core::task::execution::ExecutionMode;
#[cfg(any(test, feature = "test-support"))]
use perennial_core_store::broker::claim_plan::ClaimPlan;
#[cfg(any(test, feature = "test-support"))]
use perennial_core_store::broker::claim_plan::ClaimRoute;
pub(crate) use pool::watched_placement;
pub use pool::{
    ChildOfRun, ChildPlacement, ClaimRead, IsolatedPool, IsolatedPoolConfig, IsolatedRunPlan,
    Placed, PlacementReceipt, PlacementWatch, PoolStopReport, Submitted, TaskLimit,
};
#[cfg(any(test, feature = "test-support"))]
pub use route::{describe_claim_plan, unserved_classes_line};
pub use route::{dispatch_route, DispatchRoute};
#[cfg(any(test, feature = "test-support"))]
pub use route::{IsolatedCancelStop, IsolatedDeadline, UnservedClass};
pub use shared::{SharedPool, SharedPoolConfig};
#[cfg(any(test, feature = "test-support"))]
pub use start::{check_memory_baselines, guard_new_kind_baselines};
pub use start::{
    children_failure_while_serving, start_children, BaselineLimits, ChildrenServeFailed,
    ChildrenStart, ChildrenStartFailed,
};
pub use unseen_exit::SeatLeaseBound;
pub use wake_up_end::{
    wake_up_end, BeginOnReady, ConfirmationBegin, ConfirmationBeginFuture, SubmittedWakeUp,
    WakeUpEnd,
};
