//! The supervision of the service loops of a serving worker.
//!
//! A worker that serves runs its service loops beside each other: the claim
//! loop, the recovery turns, the purge turns, the claim renewal, the registry
//! refresh, the relays, the wakes of the waiting runs, the scheduler, the
//! linger wake router, the stop notice router, the notice pump, the worker
//! state snapshots and the feed sequencer. A loop that ends while the worker
//! serves, or that panics, leaves the worker without the work of that loop
//! (no claims, no recovery, no lease renewal, no relays). Such a worker
//! stops with the first loop that died ([`ServiceLoopDeath`]), so that the
//! process supervisor restarts it. A stop of the worker (the stop token or
//! the drain) ends every loop and is no death.
//!
//! The tasks that settle the ends of the attempts and of the wake-ups run
//! beside the loops, one for each ([`SettleTasks`]). A task that panics leaves
//! its run begun or claimed by this worker, and nothing else ends a run that a
//! live worker holds. So its panic is a death too, also while the worker stops.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::worker::error::WorkerError;
use crate::worker::held_ends::EndSubject;
use perennial_core_model::caught_future::{caught, Panicked};

/// One service of a serving worker: a loop, or the tasks that settle the ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceLoop {
    /// The claim of wake-ups and attempts, and their dispatch.
    ClaimLoop,
    /// The listener subscription that wakes the claim loop.
    ClaimWakeListener,
    /// The recovery turns (reaper, expiry, deadlines, maintenance).
    RecoveryTurns,
    /// The purge turns (the deletes of the ended runs of pinned ranges).
    PurgeTurns,
    /// The lease renewal of the claimed attempts that wait for a seat or a
    /// fresh child.
    ClaimRenewal,
    /// The refresh of the registry when its last writer is gone.
    RegistryRefresh,
    /// The relays of the separate app databases.
    AppOutboxRelays,
    /// The relay of the held commands at each relay notice.
    HeldCommandRelay,
    /// The wake of the waiters of a changed run, and the arrival of the due
    /// runs of a run limit.
    WaitingRunWakes,
    /// The scheduler.
    Scheduler,
    /// The router of the wake notices of lingering wake-ups.
    LingerWakes,
    /// The router of the stop notices of running tasks.
    StopNoticeRouter,
    /// The drain of the owed notices of the worker's pools.
    NoticePump,
    /// The worker state snapshots.
    WorkerStateSnapshots,
    /// The sequencer of the feed.
    FeedSequencer,
    /// The tasks that settle the ends of the attempts and of the wake-ups, and
    /// release claims ([`SettleTasks`]). Only a panic of one is a death.
    EndSettlement,
}

impl ServiceLoop {
    /// Every service loop that runs under [`Supervision::run`]: a test makes
    /// each of them panic. The claim wake listener is no loop of its own: the
    /// claim loop reports its stop. The end settlement is no loop: it has one
    /// task for each end.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) const SUPERVISED: [ServiceLoop; 14] = [
        Self::ClaimLoop,
        Self::RecoveryTurns,
        Self::PurgeTurns,
        Self::ClaimRenewal,
        Self::RegistryRefresh,
        Self::AppOutboxRelays,
        Self::HeldCommandRelay,
        Self::WaitingRunWakes,
        Self::Scheduler,
        Self::LingerWakes,
        Self::StopNoticeRouter,
        Self::NoticePump,
        Self::WorkerStateSnapshots,
        Self::FeedSequencer,
    ];

    /// The name of the loop, as the error of a dead worker reports it.
    pub const fn name(self) -> &'static str {
        match self {
            Self::ClaimLoop => "claim loop",
            Self::ClaimWakeListener => "claim wake listener",
            Self::RecoveryTurns => "recovery turns",
            Self::PurgeTurns => "purge turns",
            Self::ClaimRenewal => "claim renewal",
            Self::RegistryRefresh => "registry refresh",
            Self::AppOutboxRelays => "app outbox relays",
            Self::HeldCommandRelay => "held command relay",
            Self::WaitingRunWakes => "waiting run wakes",
            Self::Scheduler => "scheduler",
            Self::LingerWakes => "linger wakes",
            Self::StopNoticeRouter => "stop notice router",
            Self::NoticePump => "notice pump",
            Self::WorkerStateSnapshots => "worker state snapshots",
            Self::FeedSequencer => "feed sequencer",
            Self::EndSettlement => "end settlement",
        }
    }
}

/// Why a service is gone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceLoopCause {
    /// The loop returned while the worker served.
    EndedWhileServing,
    /// The listener of the loop's subscription stopped.
    ListenerStopped,
    /// The loop or the task panicked, with the text of its panic.
    Panicked(String),
}

impl fmt::Display for ServiceLoopCause {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EndedWhileServing => formatter.write_str("ended while the worker served"),
            Self::ListenerStopped => formatter.write_str("lost its listener"),
            Self::Panicked(text) => write!(formatter, "panicked: {text}"),
        }
    }
}

/// The first service that died: which one and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceLoopDeath {
    pub service: ServiceLoop,
    pub cause: ServiceLoopCause,
}

impl ServiceLoopDeath {
    /// The error of a worker that stopped for this death. Pure.
    pub fn into_error(self) -> WorkerError {
        WorkerError::ServiceLoopDied {
            service: self.service.name(),
            reason: self.cause.to_string(),
        }
    }
}

/// A fault that a test plants: the named service panics when it starts (for
/// the end settlement: each of its tasks).
/// Present in test builds only; a production build has no fault.
#[derive(Debug, Clone, Copy, Default)]
pub struct LoopFault {
    #[cfg(any(test, feature = "test-support"))]
    panic_in: Option<ServiceLoop>,
}

impl LoopFault {
    /// The fault that makes `service` panic when it starts.
    #[cfg(any(test, feature = "test-support"))]
    pub const fn panicking_in(service: ServiceLoop) -> Self {
        Self {
            panic_in: Some(service),
        }
    }

    /// Panics when `service` is the loop of the fault.
    #[cfg(any(test, feature = "test-support"))]
    fn trip(self, service: ServiceLoop) {
        match self.panic_in {
            Some(target) if target == service => {
                std::panic::resume_unwind(Box::new(format!(
                    "the {} was made to panic by a test",
                    service.name()
                )));
            }
            Some(_) | None => {}
        }
    }

    /// A production build plants no fault.
    #[cfg(not(any(test, feature = "test-support")))]
    fn trip(self, _service: ServiceLoop) {}
}

/// The first death of a service, and the signal that a death raised.
#[derive(Debug, Default)]
pub(super) struct ServiceDeaths {
    first: Mutex<Option<ServiceLoopDeath>>,
    raised: CancellationToken,
}

impl ServiceDeaths {
    /// Records `death` when no earlier death was recorded, and raises the
    /// signal. The first death is the one that the worker reports.
    pub(super) fn record(&self, death: ServiceLoopDeath) {
        tracing::error!(
            service = death.service.name(),
            cause = %death.cause,
            "a service of the worker died ({}: {}); the worker stops",
            death.service.name(),
            death.cause
        );
        let mut first = self.first.lock().unwrap_or_else(PoisonError::into_inner);
        if first.is_none() {
            *first = Some(death);
        }
        drop(first);
        self.raised.cancel();
    }

    /// Records that the listener of the subscription of `service` stopped.
    pub(super) fn record_listener_stopped(&self, service: ServiceLoop) {
        self.record(ServiceLoopDeath {
            service,
            cause: ServiceLoopCause::ListenerStopped,
        });
    }

    /// Resolves when a death was recorded.
    pub(super) async fn raised(&self) {
        self.raised.cancelled().await;
    }

    /// The first death, when one was recorded.
    pub(super) fn first(&self) -> Option<ServiceLoopDeath> {
        self.first
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// The tasks of a serving worker that settle the ends: each waits for the end
/// of one dispatched attempt or wake-up and writes it, writes the end of an
/// attempt that no child runs, or releases one claim. Clones share one set.
///
/// A task that panics is a defect. Its run stays begun or claimed by this
/// worker, which skips it at each claim, and no recovery pass takes a run that
/// a live worker holds. So the panic is recorded as a death of
/// [`ServiceLoop::EndSettlement`] with the run and the text: the worker stops,
/// and the reaper takes its runs.
#[derive(Clone)]
pub(super) struct SettleTasks {
    tasks: TaskTracker,
    deaths: Arc<ServiceDeaths>,
    fault: LoopFault,
}

impl SettleTasks {
    /// An empty set whose panics go to `deaths`.
    pub(super) fn new(deaths: Arc<ServiceDeaths>, fault: LoopFault) -> Self {
        Self {
            tasks: TaskTracker::new(),
            deaths,
            fault,
        }
    }

    /// Starts `settle`, which settles `subject`, on a task of its own on the
    /// current runtime.
    pub(super) fn spawn<F>(&self, subject: EndSubject, settle: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let deaths = Arc::clone(&self.deaths);
        let fault = self.fault;
        let guarded = async move {
            fault.trip(ServiceLoop::EndSettlement);
            settle.await;
        };
        let _task = self.tasks.spawn(async move {
            match caught(guarded).await {
                Ok(()) => {}
                Err(Panicked(text)) => deaths.record(ServiceLoopDeath {
                    service: ServiceLoop::EndSettlement,
                    cause: ServiceLoopCause::Panicked(format!(
                        "the settlement of {subject}: {text}"
                    )),
                }),
            }
        });
    }

    /// Waits until every task ended, also those that a task of this set
    /// started.
    pub(super) async fn finish(&self) {
        let _closed = self.tasks.close();
        self.tasks.wait().await;
    }
}

/// Runs `work`, one unit of work that a service loop starts (a recovery
/// turn, a relay pass of the held commands), on a task of its own on the
/// current runtime, and waits for its end.
///
/// The service loops of a serving worker are polled inside the one future of
/// the worker's serve, under the frames of every caller from the entry point
/// down to the join of the loops. A unit of work on its own task is polled
/// from the bottom of a runtime thread's stack instead, so its stack need
/// does not add to theirs. In a debug build the serve frames take about
/// 1 MiB of the 2 MiB stack of a runtime thread, and the relay of a held
/// `signal_or_start` takes about 0.9 MiB more: nested, they overflow it.
///
/// A panic of `work` is resumed here, so the supervision of the loop sees
/// it as the panic of its loop. Never cancelled: the loop waits for the end
/// of its unit before it returns.
pub(crate) async fn on_own_task<F>(work: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match tokio::spawn(work).await {
        Ok(output) => output,
        Err(ended) => match ended.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(cancelled) => unreachable!(
                "the task of a unit of work of a service loop is never aborted, and the loop \
                 waits for its end, yet it ended as {cancelled}"
            ),
        },
    }
}

/// What a supervised loop reads: where deaths go, the serve stop that tells
/// a stop from a death, and the planted fault.
#[derive(Clone, Copy)]
pub(super) struct Supervision<'a> {
    pub(super) deaths: &'a ServiceDeaths,
    pub(super) serve_stop: &'a CancellationToken,
    pub(super) fault: LoopFault,
}

impl Supervision<'_> {
    /// Runs the loop `future` of `service`. It gives the output of the loop,
    /// or `None` when the loop panicked. A loop that returns before the
    /// serve stop is a death ([`ServiceLoopCause::EndedWhileServing`]); a
    /// panic is a death at any time.
    pub(super) async fn run<F: Future>(
        &self,
        service: ServiceLoop,
        future: F,
    ) -> Option<F::Output> {
        let fault = self.fault;
        let guarded = async move {
            fault.trip(service);
            future.await
        };
        match caught(guarded).await {
            Ok(output) => {
                match self.serve_stop.is_cancelled() {
                    true => {}
                    false => self.deaths.record(ServiceLoopDeath {
                        service,
                        cause: ServiceLoopCause::EndedWhileServing,
                    }),
                }
                Some(output)
            }
            Err(Panicked(text)) => {
                self.deaths.record(ServiceLoopDeath {
                    service,
                    cause: ServiceLoopCause::Panicked(text),
                });
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn supervision<'a>(
        deaths: &'a ServiceDeaths,
        serve_stop: &'a CancellationToken,
    ) -> Supervision<'a> {
        Supervision {
            deaths,
            serve_stop,
            fault: LoopFault::default(),
        }
    }

    #[tokio::test]
    async fn a_loop_that_returns_before_the_stop_is_a_death_and_one_after_it_is_not() {
        let deaths = ServiceDeaths::default();
        let stop = CancellationToken::new();
        assert_eq!(
            supervision(&deaths, &stop)
                .run(ServiceLoop::Scheduler, async { 5_u8 })
                .await,
            Some(5)
        );
        assert_eq!(
            deaths.first(),
            Some(ServiceLoopDeath {
                service: ServiceLoop::Scheduler,
                cause: ServiceLoopCause::EndedWhileServing,
            })
        );

        let quiet = ServiceDeaths::default();
        let stopped = CancellationToken::new();
        stopped.cancel();
        let _output = supervision(&quiet, &stopped)
            .run(ServiceLoop::Scheduler, async { 5_u8 })
            .await;
        assert_eq!(quiet.first(), None);
    }

    #[tokio::test]
    async fn a_panicking_loop_is_a_death_with_its_text_and_the_first_death_stays() {
        let deaths = ServiceDeaths::default();
        let stop = CancellationToken::new();
        let output = supervision(&deaths, &stop)
            .run(ServiceLoop::ClaimRenewal, async {
                if std::hint::black_box(true) {
                    std::panic::resume_unwind(Box::new("the renewal broke"));
                }
                1_u8
            })
            .await;
        assert_eq!(output, None);
        let _later = supervision(&deaths, &stop)
            .run(ServiceLoop::Scheduler, async { 0_u8 })
            .await;
        assert_eq!(
            deaths.first(),
            Some(ServiceLoopDeath {
                service: ServiceLoop::ClaimRenewal,
                cause: ServiceLoopCause::Panicked("the renewal broke".to_owned()),
            })
        );
        assert!(deaths.raised.is_cancelled());
    }

    /// A task that settles an end and panics is a death that names its run and
    /// the text of the panic; one that ends is none. The set waits for both.
    #[tokio::test]
    async fn a_settle_task_that_panics_is_a_death_that_names_its_run() {
        let deaths = Arc::new(ServiceDeaths::default());
        let tasks = SettleTasks::new(Arc::clone(&deaths), LoopFault::default());
        let run = uuid::Uuid::from_u128(7);
        tasks.spawn(EndSubject::WakeUp(uuid::Uuid::from_u128(8)), async {});
        tasks.finish().await;
        assert_eq!(deaths.first(), None);

        tasks.spawn(EndSubject::TaskRun(run), async {
            std::panic::resume_unwind(Box::new("no record of the run"));
        });
        tasks.finish().await;

        assert_eq!(
            deaths.first(),
            Some(ServiceLoopDeath {
                service: ServiceLoop::EndSettlement,
                cause: ServiceLoopCause::Panicked(format!(
                    "the settlement of task run {run}: no record of the run"
                )),
            })
        );
        assert!(deaths.raised.is_cancelled());
    }

    #[test]
    fn a_stopped_listener_is_the_death_of_the_loop_that_listened() {
        let deaths = ServiceDeaths::default();
        deaths.record_listener_stopped(ServiceLoop::ClaimWakeListener);
        assert_eq!(
            deaths.first(),
            Some(ServiceLoopDeath {
                service: ServiceLoop::ClaimWakeListener,
                cause: ServiceLoopCause::ListenerStopped,
            })
        );
    }

    #[test]
    fn a_death_becomes_the_error_that_names_its_loop() {
        let error = ServiceLoopDeath {
            service: ServiceLoop::RecoveryTurns,
            cause: ServiceLoopCause::ListenerStopped,
        }
        .into_error();
        assert!(
            matches!(
                &error,
                WorkerError::ServiceLoopDied { service: "recovery turns", reason }
                    if reason == "lost its listener"
            ),
            "{error:?}"
        );
    }
}
