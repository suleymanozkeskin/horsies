//! The claim plan of a worker and the route of each claimed row. Pure.
//!
//! - A class that the worker runs children for is claimed into its own
//!   budget.
//! - A shared class that the worker runs no children for is claimed into the
//!   `ISOLATED` budget when the worker runs isolated children: a task may get
//!   more isolation than its row asks, never less.
//! - A worker with shared children only starts one isolated child while
//!   `ISOLATED` rows wait: they have a budget, and the shared classes that it
//!   has no children for do not use it.
//! - Any other class is not served.
//!
//! The budget that claimed a row decides the child kind. A shared row needs
//! its stored timeout, and a `SHARED_ASYNC` row also its cancel grace. A row
//! whose stored options give no usable value is refused on every worker: the
//! child sets it RUNNING and fails it with `WORKER_SERIALIZATION_ERROR`
//! before it resolves the task. A shared row on the `ISOLATED` budget gets
//! the refusal or the timeout of its seat work, so its outcome does not
//! depend on the child kind.
//!
//! An isolated run also gets the stop of an operator cancel
//! ([`IsolatedCancelStop`]): an `ISOLATED` row with a stored
//! `cancel_grace_micros` is killed that long after the cancel when it has not
//! ended; with none, the cancel is cooperative only. A `SHARED_ASYNC` row on
//! the `ISOLATED` budget is killed after its grace, where its seat would
//! drop it; a `SHARED_THREAD` row is cooperative only, as on its seat. The
//! stop of a lost claim ([`IsolatedClaimLostStop`]) kills after the same
//! grace, and at once for a run with a cooperative cancel only.

use std::time::Duration;

use crate::core::length::whole_micros;

use super::dispatch::ExecutionMode;
use crate::worker::executor::protocol::{
    CancelGraceMicros, IsolatedWork, RefusalReason, SharedWork, StoredOptionsRefusal,
    TaskTimeoutMicros,
};
use crate::worker::retry::{
    grace_refusal_message, timeout_refusal_message, StoredCancelGrace, StoredOptions, StoredRetry,
    StoredTimeout,
};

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

#[cfg(test)]
/// One line that names the route of each class, for the start log (Python
/// `describe_claim_plan`): `ISOLATED -> ISOLATED budget, SHARED_ASYNC -> not
/// served, ...`. Pure.
pub fn describe_claim_plan(plan: ClaimPlan) -> String {
    ExecutionMode::ALL
        .into_iter()
        .map(|class| match plan.route(class) {
            ClaimRoute::ServedBy(budget) => format!("{class} -> {budget} budget"),
            ClaimRoute::NotServed => format!("{class} -> not served"),
        })
        .collect::<Vec<String>>()
        .join(", ")
}

#[cfg(test)]
/// The start log line of the classes of which the worker claims no row, or
/// none when it serves every class (Python `_log_claim_plan`). A worker is
/// not refused for them. Pure.
pub fn unserved_classes_line(plan: ClaimPlan) -> Option<String> {
    let unserved: Vec<&'static str> = ExecutionMode::ALL
        .into_iter()
        .filter(|class| plan.route(*class) == ClaimRoute::NotServed)
        .map(ExecutionMode::as_str)
        .collect();
    match unserved.is_empty() {
        true => None,
        false => Some(format!(
            "This worker claims no rows of class {}: it runs no children that can run them",
            unserved.join(", ")
        )),
    }
}

/// The deadline an isolated parent holds for a task. When it passes, the body
/// gets a stop request and has the cancel grace of the task to stop; then the
/// parent kills the child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolatedDeadline {
    NoDeadline,
    After(TaskTimeoutMicros),
}

/// What an isolated parent does when the run of its child has not ended
/// after the operator cancel that it sent. The deadline of the run stays a
/// bound: the parent kills at the end of the grace after the cancel, and at
/// the end of the grace after the deadline at the latest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolatedCancelStop {
    /// No kill for the cancel: the run ends when its code returns, or at the
    /// end of the grace after its deadline. That grace is the default one of a
    /// task (`DEFAULT_CANCEL_GRACE_MICROS`).
    CooperativeOnly,
    /// Kill the child this long after the cancel was sent, when the run has
    /// not ended.
    KillAfterGrace(CancelGraceMicros),
}

impl IsolatedCancelStop {
    /// The public stop-request policy of this isolated cancel stop.
    pub const fn on_stop_request(self) -> crate::core::task::OnStopRequest {
        match self {
            Self::KillAfterGrace(_) => crate::core::task::OnStopRequest::KillAfterGrace,
            Self::CooperativeOnly => crate::core::task::OnStopRequest::LeaveToBody,
        }
    }
}

/// What an isolated parent does after it sent the stop of a run whose claim
/// is lost. Unlike an operator
/// cancel, a lost claim always ends in a kill when the run does not end:
/// another attempt may run the task, so the overlap is bounded by the
/// declared grace, or there is none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsolatedClaimLostStop {
    /// Kill the child this long after the stop was sent, when the run has
    /// not ended: the task declares `cancel_grace_micros`.
    KillAfterGrace(CancelGraceMicros),
    /// Kill the child at once: the task declares no cancel grace.
    KillAtOnce,
}

impl IsolatedClaimLostStop {
    /// The stop of a lost claim for a run whose operator cancel stops as
    /// `cancel_stop`: the same grace when the run has one, else at once.
    /// Pure.
    pub fn of(cancel_stop: IsolatedCancelStop) -> Self {
        match cancel_stop {
            IsolatedCancelStop::KillAfterGrace(grace) => Self::KillAfterGrace(grace),
            IsolatedCancelStop::CooperativeOnly => Self::KillAtOnce,
        }
    }
}

/// The kind of child that runs a claimed row, and what it does with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchRoute {
    /// An isolated child runs the task, or its refusal; the parent holds
    /// the deadline and the stop of an operator cancel.
    Isolated {
        work: IsolatedWork,
        deadline: IsolatedDeadline,
        cancel_stop: IsolatedCancelStop,
    },
    /// A seat of a shared async child: `AsyncTask` or `Refusal`.
    SharedAsync(SharedWork),
    /// A seat of a shared thread child: `ThreadTask` or `Refusal`.
    SharedThread(SharedWork),
}

/// The claim took a row of a class this worker does not serve. The claim
/// reads only served classes, so this names a claim that disagrees with
/// the plan; the row goes back to the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a {class} row was claimed by a worker that does not serve that class")]
pub struct UnservedClass {
    pub class: ExecutionMode,
}

/// The route of a claimed row of class `class`.
pub fn dispatch_route(
    class: ExecutionMode,
    plan: ClaimPlan,
    options: &StoredOptions,
) -> Result<DispatchRoute, UnservedClass> {
    match plan.route(class) {
        ClaimRoute::NotServed => Err(UnservedClass { class }),
        ClaimRoute::ServedBy(ExecutionMode::SharedAsync) => Ok(DispatchRoute::SharedAsync(
            match shared_async_work(options) {
                Ok((timeout_micros, cancel_grace_micros)) => SharedWork::AsyncTask {
                    timeout_micros,
                    cancel_grace_micros,
                },
                Err(refusal) => SharedWork::Refusal(refusal),
            },
        )),
        ClaimRoute::ServedBy(ExecutionMode::SharedThread) => Ok(DispatchRoute::SharedThread(
            match shared_thread_work(options) {
                Ok(timeout_micros) => SharedWork::ThreadTask { timeout_micros },
                Err(refusal) => SharedWork::Refusal(refusal),
            },
        )),
        ClaimRoute::ServedBy(ExecutionMode::Isolated) => Ok(isolated_route(class, options)),
    }
}

fn refusal_reason(text: &str) -> RefusalReason {
    RefusalReason::cut(text)
}

/// The timeout of usable options, or the refusal of options the worker
/// cannot use. Unreadable options and a retry policy that does not fit its
/// rule refuse the run as unreadable options; a timeout that does not fit
/// its rule refuses it as an invalid timeout.
fn usable_timeout(
    options: &StoredOptions,
) -> Result<Option<TaskTimeoutMicros>, StoredOptionsRefusal> {
    match options {
        StoredOptions::Unreadable { reason } => Err(StoredOptionsRefusal::OptionsUnreadable(
            refusal_reason(reason),
        )),
        StoredOptions::Readable {
            retry: StoredRetry::Invalid { reason },
            ..
        } => Err(StoredOptionsRefusal::OptionsUnreadable(refusal_reason(
            reason,
        ))),
        StoredOptions::Readable {
            timeout: StoredTimeout::Invalid(refusal),
            ..
        } => Err(StoredOptionsRefusal::TimeoutValueInvalid(refusal_reason(
            &timeout_refusal_message(*refusal),
        ))),
        StoredOptions::Readable {
            timeout: StoredTimeout::NoTimeout,
            ..
        } => Ok(None),
        StoredOptions::Readable {
            timeout: StoredTimeout::Limit(limit),
            ..
        } => Ok(Some(timeout_micros(*limit))),
    }
}

/// A stored limit as the bounded type. The stored options reader keeps a
/// limit inside the bounds, so another value is a defect.
fn timeout_micros(limit: Duration) -> TaskTimeoutMicros {
    TaskTimeoutMicros::new(whole_micros(limit))
        .expect("the stored options reader keeps a timeout inside the task timeout bounds")
}

/// A stored grace as the bounded type, under the same rule.
fn grace_micros(grace: Duration) -> CancelGraceMicros {
    CancelGraceMicros::new(whole_micros(grace))
        .expect("the stored options reader keeps a cancel grace inside its bounds")
}

fn absent_timeout(class: &str) -> StoredOptionsRefusal {
    StoredOptionsRefusal::TimeoutValueInvalid(refusal_reason(&format!(
        "stored timeout_micros is absent for execution {class}"
    )))
}

/// The work of a `SHARED_ASYNC` row: the task with its stored timeout and
/// grace, or the refusal of the first one the worker cannot use.
fn shared_async_work(
    options: &StoredOptions,
) -> Result<(TaskTimeoutMicros, CancelGraceMicros), StoredOptionsRefusal> {
    let Some(timeout) = usable_timeout(options)? else {
        return Err(absent_timeout("SHARED_ASYNC"));
    };
    match options.cancel_grace() {
        StoredCancelGrace::Grace(grace) => Ok((timeout, grace_micros(grace))),
        StoredCancelGrace::NotStored => Err(StoredOptionsRefusal::CancelGraceInvalid(
            refusal_reason("stored cancel_grace_micros is absent for execution SHARED_ASYNC"),
        )),
        StoredCancelGrace::Invalid(refusal) => Err(StoredOptionsRefusal::CancelGraceInvalid(
            refusal_reason(&grace_refusal_message(refusal)),
        )),
    }
}

/// The cancel stop of an `ISOLATED` row: the kill after its stored grace,
/// none when it stores no grace, or the refusal of a grace the worker cannot
/// use.
fn isolated_cancel_stop(
    options: &StoredOptions,
) -> Result<IsolatedCancelStop, StoredOptionsRefusal> {
    match options.cancel_grace() {
        StoredCancelGrace::NotStored => Ok(IsolatedCancelStop::CooperativeOnly),
        StoredCancelGrace::Grace(grace) => {
            Ok(IsolatedCancelStop::KillAfterGrace(grace_micros(grace)))
        }
        StoredCancelGrace::Invalid(refusal) => Err(StoredOptionsRefusal::CancelGraceInvalid(
            refusal_reason(&grace_refusal_message(refusal)),
        )),
    }
}

/// The work of a `SHARED_THREAD` row: the task with its stored timeout, or
/// the refusal of a timeout the worker cannot use.
fn shared_thread_work(options: &StoredOptions) -> Result<TaskTimeoutMicros, StoredOptionsRefusal> {
    match usable_timeout(options)? {
        Some(timeout) => Ok(timeout),
        None => Err(absent_timeout("SHARED_THREAD")),
    }
}

/// The deadline and the cancel stop of an `ISOLATED` row, or the refusal of
/// the first stored value the worker cannot use: the timeout, then the
/// grace.
fn isolated_bounds(
    options: &StoredOptions,
) -> Result<(IsolatedDeadline, IsolatedCancelStop), StoredOptionsRefusal> {
    let deadline = match usable_timeout(options)? {
        Some(timeout) => IsolatedDeadline::After(timeout),
        None => IsolatedDeadline::NoDeadline,
    };
    Ok((deadline, isolated_cancel_stop(options)?))
}

/// The route of a row on the `ISOLATED` budget. A shared row gets the
/// timeout or the refusal of its seat work.
fn isolated_route(class: ExecutionMode, options: &StoredOptions) -> DispatchRoute {
    let bounds = match class {
        ExecutionMode::Isolated => isolated_bounds(options),
        ExecutionMode::SharedAsync => shared_async_work(options).map(|(timeout, grace)| {
            (
                IsolatedDeadline::After(timeout),
                IsolatedCancelStop::KillAfterGrace(grace),
            )
        }),
        ExecutionMode::SharedThread => shared_thread_work(options).map(|timeout| {
            (
                IsolatedDeadline::After(timeout),
                IsolatedCancelStop::CooperativeOnly,
            )
        }),
    };
    match bounds {
        Ok((deadline, cancel_stop)) => {
            let cancel_grace_micros = match cancel_stop {
                IsolatedCancelStop::KillAfterGrace(grace) => grace,
                IsolatedCancelStop::CooperativeOnly => {
                    CancelGraceMicros::new(crate::core::task::DEFAULT_CANCEL_GRACE_MICROS)
                        .expect("DEFAULT_CANCEL_GRACE_MICROS is inside the cancel grace bounds")
                }
            };
            DispatchRoute::Isolated {
                work: IsolatedWork::Run {
                    cancel_grace_micros,
                },
                deadline,
                cancel_stop,
            }
        }
        Err(refusal) => DispatchRoute::Isolated {
            work: IsolatedWork::Refusal(refusal),
            deadline: IsolatedDeadline::NoDeadline,
            cancel_stop: IsolatedCancelStop::CooperativeOnly,
        },
    }
}
