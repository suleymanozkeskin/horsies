//! The crash plan of a test runtime: where the next pass of the engine dies.
//!
//! The engine reads the plan at the named sites ([`crash_site`]), one site
//! for each [`CrashPoint`]. The plan is a task-local value: a task that no
//! runtime started has none, and a site then costs one task-local read. The
//! crash unwinds with the typed payload [`CrashUnwind`], raised with
//! `resume_unwind` (no panic hook runs). The runtime catches it at the step
//! boundary ([`run_with_plan`]); every other panic goes on unwinding.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use super::faults_not_met::note_not_met;

/// Where the next run of the engine dies, as a process crash would.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CrashPoint {
    AfterSendCommit,
    AfterClaimCommit,
    AfterBeginCommit,
    /// The body of an attempt runs to its end, and its child process dies before
    /// the end reaches the worker.
    ChildProcessDiesInBody,
    BeforeEndCommit,
    AfterEndCommit,
    AfterWakeUpClaimCommit,
    AfterWakeUpBeginCommit,
    /// The child process of a wake-up dies before the wake-up commits its end. The
    /// worker lives on and settles the exit: the wake-up counts as a crash of the
    /// workflow run.
    ChildProcessDiesInWakeUp,
    BeforeWakeUpSliceCommit,
    AfterWakeUpSliceCommit,
    /// After the workflow run's step frontier commits.
    AfterFrontierCommit,
    /// After a call of a durable body on another run (a send, a start, a
    /// signal, a command, a read) commits with its record.
    AfterRecordedCallCommit,
    BeforeDatabaseStepCommit,
    /// After a durable run moved to its next segment.
    AfterSegmentCommit,
    AfterQuarantineCommit,
    /// After the run's end commits and before local notice delivery.
    AfterRunEndBeforeNotice,
}

impl CrashPoint {
    /// Every crash point, in the order of the declaration.
    pub const ALL: [CrashPoint; 17] = [
        CrashPoint::AfterSendCommit,
        CrashPoint::AfterClaimCommit,
        CrashPoint::AfterBeginCommit,
        CrashPoint::ChildProcessDiesInBody,
        CrashPoint::BeforeEndCommit,
        CrashPoint::AfterEndCommit,
        CrashPoint::AfterWakeUpClaimCommit,
        CrashPoint::AfterWakeUpBeginCommit,
        CrashPoint::ChildProcessDiesInWakeUp,
        CrashPoint::BeforeWakeUpSliceCommit,
        CrashPoint::AfterWakeUpSliceCommit,
        CrashPoint::AfterFrontierCommit,
        CrashPoint::AfterRecordedCallCommit,
        CrashPoint::BeforeDatabaseStepCommit,
        CrashPoint::AfterSegmentCommit,
        CrashPoint::AfterQuarantineCommit,
        CrashPoint::AfterRunEndBeforeNotice,
    ];
}

impl CrashPoint {
    /// The text of the point in the clients: the v9 `CrashPoint` value. Pure.
    pub const fn wire_text(self) -> &'static str {
        match self {
            CrashPoint::AfterSendCommit => "AFTER_SEND_COMMIT",
            CrashPoint::AfterClaimCommit => "AFTER_CLAIM_COMMIT",
            CrashPoint::AfterBeginCommit => "AFTER_BEGIN_COMMIT",
            CrashPoint::ChildProcessDiesInBody => "CHILD_PROCESS_DIES_IN_BODY",
            CrashPoint::BeforeEndCommit => "BEFORE_END_COMMIT",
            CrashPoint::AfterEndCommit => "AFTER_END_COMMIT",
            CrashPoint::AfterWakeUpClaimCommit => "AFTER_WAKE_UP_CLAIM_COMMIT",
            CrashPoint::AfterWakeUpBeginCommit => "AFTER_WAKE_UP_BEGIN_COMMIT",
            CrashPoint::ChildProcessDiesInWakeUp => "CHILD_PROCESS_DIES_IN_WAKE_UP",
            CrashPoint::BeforeWakeUpSliceCommit => "BEFORE_WAKE_UP_SLICE_COMMIT",
            CrashPoint::AfterWakeUpSliceCommit => "AFTER_WAKE_UP_SLICE_COMMIT",
            CrashPoint::AfterFrontierCommit => "AFTER_FRONTIER_COMMIT",
            CrashPoint::AfterRecordedCallCommit => "AFTER_RECORDED_CALL_COMMIT",
            CrashPoint::BeforeDatabaseStepCommit => "BEFORE_DATABASE_STEP_COMMIT",
            CrashPoint::AfterSegmentCommit => "AFTER_SEGMENT_COMMIT",
            CrashPoint::AfterQuarantineCommit => "AFTER_QUARANTINE_COMMIT",
            CrashPoint::AfterRunEndBeforeNotice => "AFTER_RUN_END_BEFORE_NOTICE",
        }
    }

    /// The point of the text `text`, when it is one. Pure.
    pub fn of_wire_text(text: &str) -> Option<CrashPoint> {
        CrashPoint::ALL
            .iter()
            .copied()
            .find(|point| point.wire_text() == text)
    }
}

/// The payload of the unwind that a crash raises.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CrashUnwind {
    pub point: CrashPoint,
}

/// The point that the next pass dies at, shared between the runtime and the
/// tasks that run the engine for it. At most one point is armed.
#[derive(Debug, Clone, Default)]
pub struct CrashPlan {
    arms: Arc<Mutex<CrashArms>>,
}

/// The armed point, and the points that another point replaced before a pass
/// reached them.
#[derive(Debug, Default)]
struct CrashArms {
    armed: Option<CrashPoint>,
    replaced: Vec<CrashPoint>,
}

impl CrashPlan {
    /// A plan with no point armed.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, CrashArms> {
        self.arms.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Arms `point`; an earlier armed point is replaced, and stands in
    /// [`CrashPlan::not_met`]. A point that is armed already stays armed.
    pub fn arm(&self, point: CrashPoint) {
        let mut arms = self.lock();
        match arms.armed.replace(point) {
            Some(earlier) if earlier != point => note_not_met(&mut arms.replaced, earlier),
            Some(_) | None => {}
        }
    }

    /// The armed point, if any.
    pub fn armed(&self) -> Option<CrashPoint> {
        self.lock().armed
    }

    /// The points that were armed and that no pass reached: the replaced
    /// ones, then the one that is still armed.
    pub(super) fn not_met(&self) -> Vec<CrashPoint> {
        let arms = self.lock();
        let mut points = arms.replaced.clone();
        if let Some(armed) = arms.armed {
            note_not_met(&mut points, armed);
        }
        points
    }

    /// Disarms the plan when `point` is armed; true when it was.
    pub(crate) fn take_if(&self, point: CrashPoint) -> bool {
        let mut arms = self.lock();
        match arms.armed == Some(point) {
            true => {
                arms.armed = None;
                true
            }
            false => false,
        }
    }
}

tokio::task_local! {
    static CRASH_PLAN: CrashPlan;
}

/// The site of `point` in the engine: when the plan of the running task
/// has `point` armed, it disarms the plan and unwinds with [`CrashUnwind`].
/// With no plan (any task that no test runtime runs), it does nothing.
pub(crate) fn crash_site(point: CrashPoint) {
    let fired = CRASH_PLAN
        .try_with(|plan| plan.take_if(point))
        .unwrap_or(false);
    if fired {
        resume_unwind(Box::new(CrashUnwind { point }));
    }
}

/// Whether `point` is armed in the plan of the running task; when it is,
/// the plan is disarmed. For a point whose crash is no unwind of the
/// engine: the death of a child process, which the worker settles.
pub(crate) fn crash_pending(point: CrashPoint) -> bool {
    CRASH_PLAN
        .try_with(|plan| plan.take_if(point))
        .unwrap_or(false)
}

/// The crash plan of the running task, when a test runtime runs it. A task
/// that the engine starts for a call (a context call of a wake-up) takes this
/// plan along with [`with_crash_plan`], so its sites fire as the sites of the
/// task that started it.
pub(crate) fn current_crash_plan() -> Option<CrashPlan> {
    CRASH_PLAN.try_with(CrashPlan::clone).ok()
}

/// Runs `future` with `plan` as the crash plan of its task, when there is a
/// plan; with none, it runs `future` as it is.
pub(crate) async fn with_crash_plan<F: Future>(plan: Option<CrashPlan>, future: F) -> F::Output {
    match plan {
        Some(plan) => CRASH_PLAN.scope(plan, future).await,
        None => future.await,
    }
}

/// Runs `future` with `plan` as the crash plan of its task. A crash ends it
/// with `Err(CrashUnwind)`; any other panic goes on unwinding.
pub(crate) async fn run_with_plan<F: Future>(
    plan: CrashPlan,
    future: F,
) -> Result<F::Output, CrashUnwind> {
    CRASH_PLAN
        .scope(
            plan,
            CatchCrash {
                future: Box::pin(future),
            },
        )
        .await
}

/// The child process that ran a wake-up died: [`CrashPoint::ChildProcessDiesInWakeUp`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WakeUpChildDied;

/// Runs `wake_up`, the engine of a wake-up, on the crash plan of its task.
///
/// Errors: [`WakeUpChildDied`] when the child process of the wake-up died. Every
/// other crash is one of the worker: it goes on unwinding.
pub(crate) async fn until_the_child_dies<F: Future>(
    wake_up: F,
) -> Result<F::Output, WakeUpChildDied> {
    let ran = CatchCrash {
        future: Box::pin(wake_up),
    };
    match ran.await {
        Ok(output) => Ok(output),
        Err(crash) if crash.point == CrashPoint::ChildProcessDiesInWakeUp => Err(WakeUpChildDied),
        Err(crash) => resume_unwind(Box::new(crash)),
    }
}

/// A future whose crash unwind is caught in the poll that raised it.
struct CatchCrash<F: Future> {
    future: Pin<Box<F>>,
}

impl<F: Future> Future for CatchCrash<F> {
    type Output = Result<F::Output, CrashUnwind>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let future = self.future.as_mut();
        match catch_unwind(AssertUnwindSafe(|| future.poll(cx))) {
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => match payload.downcast::<CrashUnwind>() {
                Ok(crash) => Poll::Ready(Err(*crash)),
                Err(other) => resume_unwind(other),
            },
        }
    }
}

/// Whether `payload` is the unwind of a crash.
pub(crate) fn is_crash_payload(payload: &(dyn std::any::Any + Send)) -> bool {
    payload.is::<CrashUnwind>()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A site with no plan does nothing; a site of the armed point unwinds
    /// once, and the plan is disarmed after it.
    #[tokio::test]
    async fn an_armed_site_unwinds_once_and_an_unarmed_site_does_nothing() {
        crash_site(CrashPoint::AfterClaimCommit);
        let plan = CrashPlan::new();
        plan.arm(CrashPoint::AfterBeginCommit);
        let other = run_with_plan(plan.clone(), async {
            crash_site(CrashPoint::AfterClaimCommit);
            5_u32
        })
        .await;
        assert_eq!(other, Ok(5));
        assert_eq!(plan.armed(), Some(CrashPoint::AfterBeginCommit));
        let crashed = run_with_plan(plan.clone(), async {
            crash_site(CrashPoint::AfterBeginCommit);
            5_u32
        })
        .await;
        assert_eq!(
            crashed,
            Err(CrashUnwind {
                point: CrashPoint::AfterBeginCommit
            })
        );
        assert_eq!(plan.armed(), None);
    }

    /// A point that another point replaced, or that is still armed, was not
    /// met. A point that is armed again before it fired is one arm.
    #[test]
    fn a_replaced_point_and_a_point_that_is_still_armed_are_not_met() {
        let plan = CrashPlan::new();
        assert!(plan.not_met().is_empty());
        plan.arm(CrashPoint::AfterClaimCommit);
        plan.arm(CrashPoint::AfterClaimCommit);
        assert!(plan.take_if(CrashPoint::AfterClaimCommit));
        assert!(plan.not_met().is_empty());
        plan.arm(CrashPoint::AfterBeginCommit);
        plan.arm(CrashPoint::BeforeEndCommit);
        assert_eq!(
            plan.not_met(),
            [CrashPoint::AfterBeginCommit, CrashPoint::BeforeEndCommit]
        );
        assert!(plan.take_if(CrashPoint::BeforeEndCommit));
        assert_eq!(plan.not_met(), [CrashPoint::AfterBeginCommit]);
    }

    /// Every other panic goes on unwinding past the crash catch.
    #[tokio::test]
    async fn a_panic_that_is_no_crash_is_not_caught() {
        let outcome = tokio::spawn(async {
            run_with_plan(CrashPlan::new(), async {
                if std::hint::black_box(true) {
                    resume_unwind(Box::new("a defect"));
                }
            })
            .await
        })
        .await;
        let Err(joined) = outcome else {
            panic!("the defect was swallowed");
        };
        assert!(joined.is_panic());
    }
}
