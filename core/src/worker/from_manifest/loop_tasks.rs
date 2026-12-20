//! A test probe of the service loops of a serving worker: the serve marks
//! the task that runs its loops ([`ServeTaskMark`]), and each unit of work
//! of a loop reports the task it runs in ([`unit_runs`]).
//!
//! A unit of work that runs in the task of a serve is polled under the
//! frames of the serve chain; a unit on a task of its own is polled from the
//! bottom of a runtime thread's stack (`supervision::on_own_task`). The
//! counts are of every worker of the test process, from its start. Test
//! builds only.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::task::Id;

use super::supervision::ServiceLoop;

/// The units of work of one service loop that ran in the test process.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct LoopUnits {
    /// The units that ran.
    pub(crate) ran: u64,
    /// The units that ran in the task of a serve.
    pub(crate) in_a_serve_task: u64,
}

/// What the probe saw. Both lists are bounded: the serves that run at once
/// in the test process, and one entry per service loop.
struct Seen {
    /// The task of each serve that runs now; one entry per serve. `None`
    /// is a serve that runs outside a task (a `block_on`).
    serve_tasks: Vec<Option<Id>>,
    units: Vec<(ServiceLoop, LoopUnits)>,
}

static SEEN: Mutex<Seen> = Mutex::new(Seen {
    serve_tasks: Vec::new(),
    units: Vec::new(),
});

fn seen() -> MutexGuard<'static, Seen> {
    // A poisoned lock means a panic while it was held; the lists are valid.
    SEEN.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The mark of the serve that runs in the current task, from [`Self::here`]
/// until its drop.
pub(crate) struct ServeTaskMark {
    task: Option<Id>,
}

impl ServeTaskMark {
    /// Marks the current task as the task of a serve.
    pub(crate) fn here() -> Self {
        let task = tokio::task::try_id();
        seen().serve_tasks.push(task);
        Self { task }
    }
}

impl Drop for ServeTaskMark {
    fn drop(&mut self) {
        let mut seen = seen();
        let at = seen.serve_tasks.iter().position(|task| *task == self.task);
        match at {
            Some(at) => {
                let _unmarked: Option<Id> = seen.serve_tasks.swap_remove(at);
            }
            None => panic!(
                "the serve task {:?} was unmarked before its mark dropped",
                self.task
            ),
        }
    }
}

/// Counts one unit of work of `service`, and whether it runs in the task of
/// a serve.
pub(crate) fn unit_runs(service: ServiceLoop) {
    let task = tokio::task::try_id();
    let mut seen = seen();
    let in_a_serve_task = seen.serve_tasks.contains(&task);
    let units = match seen.units.iter().position(|(seen, _)| *seen == service) {
        Some(at) => &mut seen.units[at].1,
        None => {
            seen.units.push((service, LoopUnits::default()));
            let last = seen.units.len() - 1;
            &mut seen.units[last].1
        }
    };
    units.ran = units.ran.saturating_add(1);
    if in_a_serve_task {
        units.in_a_serve_task = units.in_a_serve_task.saturating_add(1);
    }
}

/// `work`, which counts itself as one unit of work of `service` when it is
/// first polled ([`unit_runs`]). The wrapper holds `work` on the heap: a
/// serve that holds it then holds a pointer, so the probe adds no stack to
/// a serve future that a test awaits on its own thread.
pub(crate) fn reporting<F: std::future::Future>(service: ServiceLoop, work: F) -> Reporting<F> {
    Reporting {
        service,
        counted: Counted::NotYet,
        work: Box::pin(work),
    }
}

/// Whether a [`Reporting`] future counted its unit of work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Counted {
    NotYet,
    Counted,
}

/// The future of [`reporting`].
pub(crate) struct Reporting<F> {
    service: ServiceLoop,
    counted: Counted,
    work: std::pin::Pin<Box<F>>,
}

impl<F: std::future::Future> std::future::Future for Reporting<F> {
    type Output = F::Output;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        let this = self.get_mut();
        match this.counted {
            Counted::NotYet => {
                unit_runs(this.service);
                this.counted = Counted::Counted;
            }
            Counted::Counted => {}
        }
        this.work.as_mut().poll(cx)
    }
}

/// The units of work of `service` that ran in the test process until now.
pub(crate) fn units_of(service: ServiceLoop) -> LoopUnits {
    seen()
        .units
        .iter()
        .find(|(seen, _)| *seen == service)
        .map_or(LoopUnits::default(), |(_, units)| *units)
}
