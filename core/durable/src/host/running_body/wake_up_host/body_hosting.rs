//! Where the bodies of one child process run: the seat threads of a shared
//! thread child, and the poll timing of a shared async child.
//!
//! - A shared thread child starts one thread per thread seat at boot
//!   ([`SeatThreads::start`]). The OS refuses a thread at boot, as a named
//!   [`SeatThreadRefused`], and never later as a stuck occupant: a refusal
//!   and a stuck body are two causes with two ends.
//! - A seat thread runs the jobs of its child, one at a time: the whole run
//!   of a thread task, or the engine of a wake-up body. A job that blocks
//!   its thread holds its seat only. A seat holds one job, so the jobs
//!   waiting for a thread never pass the seats of the child.
//! - A shared async child times the polls of its wake-up bodies
//!   ([`TimedBodies`]), as it times the polls of its task bodies, so a body
//!   that holds a runtime thread past the blocked-loop limit is reported.
//! - [`BodyHosting`] is the fact of the child. The child host decides it at boot and every
//!   hosted wake-up carries it (`HostedWakeUp::body_hosting`); no process-wide setting exists.
//! - Effects: [`SeatThreads::start`] starts threads; [`SeatThreads::run`]
//!   queues one job; nothing else.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::mpsc::{Receiver, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, PoisonError};
use std::{fmt, io, thread};

use uuid::Uuid;

use super::WakeUpBodyDecision;
use perennial_core_model::core::reported_work::DispatchNumber;
use perennial_core_model::thread_end::telling_its_end;

/// The work of one seat thread for one run: it ends when the run's seat is
/// free again.
pub type SeatJob = Box<dyn FnOnce() + Send + 'static>;

/// How a thread is started: with its name and its work. The OS starter is
/// [`os_thread_starter`]; a test gives a starter that refuses.
pub type ThreadStarter<'a> = dyn FnMut(&str, SeatJob) -> io::Result<()> + 'a;

/// The threads of the seats of a shared thread child, with the queue of
/// their jobs. Cloning shares the same threads.
#[derive(Clone)]
pub struct SeatThreads {
    jobs: SyncSender<SeatJob>,
}

/// The OS refused the thread `index` (from 1) of `seats` at boot. The
/// threads that started before it end with the process.
#[derive(Debug)]
pub struct SeatThreadRefused {
    pub index: usize,
    pub seats: usize,
    pub source: io::Error,
}

impl fmt::Display for SeatThreadRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the OS refused seat thread {} of {}: {}",
            self.index, self.seats, self.source
        )
    }
}

impl std::error::Error for SeatThreadRefused {}

/// Why a job did not reach a seat thread. No job ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeatJobRefused {
    /// More jobs wait than the child has seats: a defect of the caller,
    /// which takes a seat before it queues a job.
    MoreJobsThanSeats,
    /// Every seat thread ended (each one panicked): no thread takes a job.
    SeatThreadsEnded,
}

impl fmt::Display for SeatJobRefused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MoreJobsThanSeats => {
                f.write_str("more jobs wait for a seat thread than the child has seats")
            }
            Self::SeatThreadsEnded => f.write_str("every seat thread of the child ended"),
        }
    }
}

impl std::error::Error for SeatJobRefused {}

/// The starter of the OS: one named thread that runs `work`.
pub fn os_thread_starter(name: &str, work: SeatJob) -> io::Result<()> {
    thread::Builder::new()
        .name(name.to_owned())
        .spawn(work)
        .map(|_detached| ())
}

impl SeatThreads {
    /// Starts `seats` threads named `name`, one per seat.
    ///
    /// Errors: the first thread that the OS refuses. Threads that started
    /// before it stay idle until the process ends.
    pub fn start(seats: NonZeroUsize, name: &str) -> Result<Self, SeatThreadRefused> {
        Self::start_with(seats, name, &mut os_thread_starter)
    }

    /// [`Self::start`] with `starter` in place of the OS (the seam of the
    /// tests).
    pub fn start_with(
        seats: NonZeroUsize,
        name: &str,
        starter: &mut ThreadStarter<'_>,
    ) -> Result<Self, SeatThreadRefused> {
        let (jobs, queue) = std::sync::mpsc::sync_channel::<SeatJob>(seats.get());
        let queue = Arc::new(Mutex::new(queue));
        for index in 1..=seats.get() {
            let waiting = Arc::clone(&queue);
            let body = move || telling_its_end(move || serve_jobs(&waiting));
            let started = starter(name, Box::new(body));
            if let Err(source) = started {
                return Err(SeatThreadRefused {
                    index,
                    seats: seats.get(),
                    source,
                });
            }
        }
        Ok(Self { jobs })
    }

    /// Queues `job` for the next idle seat thread. Never blocks.
    ///
    /// Errors: see [`SeatJobRefused`]; the job did not run.
    pub fn run(&self, job: SeatJob) -> Result<(), SeatJobRefused> {
        self.jobs.try_send(job).map_err(|refused| match refused {
            TrySendError::Full(_) => SeatJobRefused::MoreJobsThanSeats,
            TrySendError::Disconnected(_) => SeatJobRefused::SeatThreadsEnded,
        })
    }
}

/// The loop of one seat thread: takes a job, runs it, and ends when the
/// queue is closed.
fn serve_jobs(queue: &Mutex<Receiver<SeatJob>>) {
    loop {
        let next = {
            // A poisoned lock means a panic while it was held; the queue is
            // valid.
            let waiting = queue.lock().unwrap_or_else(PoisonError::into_inner);
            waiting.recv()
        };
        match next {
            Ok(job) => job(),
            Err(_queue_closed) => return,
        }
    }
}

/// The body of a wake-up as a future that gives its decision.
pub type BodyFuture = Pin<Box<dyn Future<Output = WakeUpBodyDecision> + Send + 'static>>;

/// A child that times the polls of its wake-up bodies.
pub trait TimedBodies: Send + Sync {
    /// `body` of the wake-up with dispatch number `dispatch` of the workflow
    /// run `workflow_run_id`, with each of its polls timed until it is
    /// dropped. A report of a blocked poll names both.
    fn timed(
        &self,
        dispatch: DispatchNumber,
        workflow_run_id: Uuid,
        body: BodyFuture,
    ) -> BodyFuture;
}

/// How the child process of this fact runs its wake-up bodies.
#[derive(Clone)]
pub enum BodyHosting {
    /// Tasks of the runtime, no timing: an isolated child, and a process
    /// that never booted a child.
    RuntimeTasks,
    /// Tasks of the runtime whose polls are timed: a shared async child.
    TimedRuntimeTasks(Arc<dyn TimedBodies>),
    /// The seat threads of a shared thread child.
    SeatThreads(SeatThreads),
}

impl std::fmt::Debug for BodyHosting {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::RuntimeTasks => "RuntimeTasks",
            Self::TimedRuntimeTasks(_) => "TimedRuntimeTasks",
            Self::SeatThreads(_) => "SeatThreads",
        };
        formatter.write_str(name)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Barrier;
    use std::time::Duration;

    use perennial_core_model::thread_end::before_this_thread_ends;

    use super::*;

    fn seats(count: usize) -> NonZeroUsize {
        NonZeroUsize::new(count).expect("a test seat count is above 0")
    }

    /// A thread child boots one thread per seat: as many jobs as seats run
    /// at the same time, which only happens on that many threads.
    #[test]
    fn a_thread_child_starts_one_thread_per_seat() {
        const SEATS: usize = 4;
        let started = AtomicUsize::new(0);
        let mut counting = |name: &str, work: SeatJob| {
            started.fetch_add(1, Ordering::SeqCst);
            os_thread_starter(name, work)
        };
        let threads =
            SeatThreads::start_with(seats(SEATS), "seat-test", &mut counting).expect("starts");
        assert_eq!(started.load(Ordering::SeqCst), SEATS);
        let meeting = Arc::new(Barrier::new(SEATS + 1));
        for _ in 0..SEATS {
            let at = Arc::clone(&meeting);
            threads
                .run(Box::new(move || {
                    let _leader = at.wait();
                }))
                .expect("a seat takes the job");
        }
        let _leader = meeting.wait();
    }

    /// A job of the host language can hold something for its thread between two jobs.
    #[test]
    fn a_seat_thread_runs_what_a_job_left_for_the_end_of_the_thread() {
        static ENDS: AtomicUsize = AtomicUsize::new(0);
        let mut thread = None;
        let mut keeping = |_name: &str, work: SeatJob| {
            thread = Some(thread::spawn(work));
            Ok(())
        };
        let threads = SeatThreads::start_with(seats(1), "seat-test", &mut keeping).expect("starts");
        threads
            .run(Box::new(|| {
                let left = before_this_thread_ends(|| {
                    let _before = ENDS.fetch_add(1, Ordering::SeqCst);
                });
                assert_eq!(left, Ok(()));
            }))
            .expect("the seat takes the job");
        drop(threads);
        let thread = thread.expect("the starter ran");
        thread.join().expect("the seat thread ends");
        assert_eq!(ENDS.load(Ordering::SeqCst), 1);
    }

    /// A refused thread fails the boot and names which thread and why; the
    /// threads before it are not used.
    #[test]
    fn a_refused_seat_thread_fails_the_boot_with_its_cause() {
        let mut calls = 0_usize;
        let mut refusing = |name: &str, work: SeatJob| {
            calls += 1;
            match calls {
                3 => Err(io::Error::from_raw_os_error(libc::EAGAIN)),
                _ => os_thread_starter(name, work),
            }
        };
        let Err(refused) = SeatThreads::start_with(seats(4), "seat-test", &mut refusing) else {
            panic!("the third thread was refused, so the start fails");
        };
        assert_eq!((refused.index, refused.seats), (3, 4));
        assert_eq!(refused.source.raw_os_error(), Some(libc::EAGAIN));
        assert!(
            refused.to_string().contains("seat thread 3 of 4"),
            "{refused}"
        );
    }

    /// A job that blocks its thread holds one seat only: the other seats
    /// still run their jobs.
    #[test]
    fn a_job_that_blocks_its_thread_holds_its_seat_only() {
        let threads = SeatThreads::start(seats(2), "seat-test").expect("starts");
        let release = Arc::new(Barrier::new(2));
        let held = Arc::clone(&release);
        threads
            .run(Box::new(move || {
                let _leader = held.wait();
            }))
            .expect("the first seat takes the job");
        let (done, ran) = std::sync::mpsc::channel();
        threads
            .run(Box::new(move || {
                let _sent = done.send(());
            }))
            .expect("the second seat takes the job");
        assert_eq!(ran.recv_timeout(Duration::from_secs(5)), Ok(()));
        let _leader = release.wait();
    }

    /// More queued jobs than seats is refused at once, and nothing runs for
    /// the refused job.
    #[test]
    fn a_job_past_the_seats_is_refused() {
        let mut kept: Vec<SeatJob> = Vec::new();
        let mut never_runs = |_name: &str, work: SeatJob| {
            kept.push(work);
            Ok(())
        };
        let threads = SeatThreads::start_with(seats(1), "seat-test", &mut never_runs)
            .expect("the starter takes the thread");
        threads.run(Box::new(|| {})).expect("the queue has room");
        assert_eq!(
            threads.run(Box::new(|| {})),
            Err(SeatJobRefused::MoreJobsThanSeats)
        );
    }

    /// With no seat thread alive the queue is closed, and the job is
    /// refused with that cause.
    #[test]
    fn a_job_with_no_seat_thread_left_is_refused() {
        let mut dropping = |_name: &str, work: SeatJob| {
            drop(work);
            Ok(())
        };
        let threads =
            SeatThreads::start_with(seats(1), "seat-test", &mut dropping).expect("starts");
        assert_eq!(
            threads.run(Box::new(|| {})),
            Err(SeatJobRefused::SeatThreadsEnded)
        );
    }
}
