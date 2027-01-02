//! The scope of the code of one wake-up: its durable body and the calls of the
//! context of that body, or its graph builder, and the work that this code
//! starts.
//!
//! The seat of a wake-up is held until that code ended. The drop of the future
//! of a body is not its end: the body of a host program runs on the loop or on
//! a thread of the host, and it can leave work there (a task, a timer, a call
//! in a thread). The host enters each of them into the scope
//! ([`RunHandle::register_host_work`](super::run_work::RunHandle::register_host_work)),
//! and the wake-up holds its seat until nothing of the scope is alive
//! ([`WakeUpBodyScope::all_ended`]). So neither a later wake-up of the run nor
//! another run starts on the seat beside code of this wake-up.
//!
//! An inline step has a scope of its own inside this one
//! ([`WakeUpBodyScope::attempt`]): its body reads the facts and the stop of its
//! attempt. The end of a step whose body ended by itself waits for nothing that
//! the body left; the wake-up waits for it.
//!
//! The work that code left has a cancel grace first when that code ended by
//! itself, as the work of a queued run has. The work of code that was stopped is
//! asked to stop at once.
//!
//! The cancel rounds are over before the host of the wake-up gives up. So an end
//! that waits for them is written, however late the code ended and however long
//! the grace of its task is ([`WakeUpTime`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::Duration;

use tokio::sync::OnceCell;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::run_work::{Alive, InlineAttemptScope, LeftWorkTime, RoundsEnd, RunScope};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::reported_work::STUCK_REPORT_DELAY;
use perennial_core_model::core::task::TaskAttempt;

/// The time between the last cancel round of stopped work and the moment at which
/// the host gives up: the engine writes the end of the wake-up in it. Engine
/// tuning: the end is one short transaction. With less time a slow commit comes too
/// late, and the worker records a killed child in place of the cause of a
/// quarantine. With more time stopped work is asked again sooner. The value changes
/// no promise: the worker ends a wake-up whose end was not written.
const END_WRITE_TIME: Duration = Duration::from_secs(1);

/// The time of one run of the code of a wake-up, as its host counts it.
#[derive(Debug, Clone, Copy)]
pub struct WakeUpTime {
    /// What is left of the time limit of the wake-up now. The stop of the wake-up
    /// comes then, if it did not come before.
    pub left: Duration,
    /// The cancel grace of the wake-up policy. The host waits so long after the
    /// time limit, and then it gives up: it reports the wake-up as stuck. The work
    /// that the body or the builder left has the same grace.
    pub cancel_grace: Duration,
}

/// The scope of one piece of code of the wake-up, and the cancel grace of the
/// work that this code leaves.
#[derive(Clone)]
struct ScopeOfCode {
    scope: RunScope,
    cancel_grace: Duration,
}

/// The code of one run of a wake-up, and the work that it starts. A wake-up
/// that lingers runs its body again: each run has a scope of its own.
pub struct WakeUpBodyScope {
    /// The body or the builder, the calls of the body, and their work.
    own: ScopeOfCode,
    /// The attempts of the inline steps that can hold work: the one that runs,
    /// and each one that ended and left work alive.
    attempts: Mutex<Vec<ScopeOfCode>>,
    /// The stop of the wake-up: its time limit, or the stop of the worker.
    stop: CancellationToken,
    /// The latest end of the grace of work whose code ended by itself: the cancel
    /// rounds take [`STUCK_REPORT_DELAY`], and are over at the time limit.
    graces_end_by: Instant,
    /// The latest time of the later rounds of stopped work: after them the engine
    /// has [`END_WRITE_TIME`] before the host gives up.
    later_rounds_by: Instant,
    /// Set when the left work ended, or did not stop after its cancel rounds.
    rounds_over: OnceCell<()>,
}

impl WakeUpBodyScope {
    /// The scope of one run of the code of a wake-up of the workflow run
    /// `workflow_run_id`, which starts now, has the time `time`, and is stopped by
    /// `stop`. The scope holds no work.
    pub fn new(workflow_run_id: Uuid, time: WakeUpTime, stop: CancellationToken) -> Self {
        let WakeUpTime { left, cancel_grace } = time;
        let now = Instant::now();
        let until_the_host_gives_up = left.saturating_add(cancel_grace);
        Self {
            own: ScopeOfCode {
                scope: RunScope::of_wake_up(workflow_run_id),
                cancel_grace,
            },
            attempts: Mutex::new(Vec::new()),
            stop,
            graces_end_by: now + left.saturating_sub(STUCK_REPORT_DELAY),
            later_rounds_by: now
                + until_the_host_gives_up.saturating_sub(STUCK_REPORT_DELAY + END_WRITE_TIME),
            rounds_over: OnceCell::new(),
        }
    }

    /// The time from now to the later cancel rounds of stopped code of the wake-up
    /// that has `grace` left of its cancel grace. The rounds come sooner when the
    /// host would give up before they are over.
    pub(crate) fn time_to_the_later_rounds(&self, grace: Duration) -> Duration {
        grace.min(
            self.later_rounds_by
                .saturating_duration_since(Instant::now()),
        )
    }

    fn attempts(&self) -> MutexGuard<'_, Vec<ScopeOfCode>> {
        // A panic while the list was locked leaves a whole list.
        self.attempts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `body`, the durable body or the graph builder, as the code of the
    /// wake-up. Work that it registers belongs to the wake-up
    /// ([`current_run`](super::run_work::current_run)).
    ///
    /// A drop of this future before the end of `body` stops that work. `body` is
    /// dropped after it, so a host that cancels its code at the drop counts one
    /// cancel, not two.
    pub async fn run_body<F: Future>(&self, body: F) -> F::Output {
        self.own.scope.run_code(body).await
    }

    /// The body did not end by itself: a suspend, a failure or a stop ended it.
    /// The wake-up takes no new work, and the first cancel round asks the work
    /// of the body to stop.
    pub(crate) fn body_was_stopped(&self) {
        self.own.scope.stop_work();
    }

    /// `call`, a call of the context of the body, as a part of the code of the
    /// wake-up: the body of a database step enters its work into the wake-up.
    /// The end of the call stops nothing.
    pub fn run_call<F: Future>(&self, call: F) -> impl Future<Output = F::Output> {
        self.own.scope.within(call)
    }

    /// Runs `part` on the calling thread as a part of the code of the wake-up:
    /// the drop of the body.
    pub(crate) fn run_now<R>(&self, part: impl FnOnce() -> R) -> R {
        self.own.scope.within_now(part)
    }

    /// The scope of an attempt of an inline step of this wake-up, with the
    /// facts `facts` and the cancel grace `cancel_grace` of its task. The
    /// wake-up waits for the work that the attempt leaves
    /// ([`Self::all_ended`]), however the attempt ends.
    ///
    /// The attempts of a wake-up run one after the other, so an earlier one that
    /// holds no work now is over, and leaves the list.
    pub fn attempt(&self, facts: TaskAttempt, cancel_grace: Duration) -> InlineAttemptScope {
        let attempt = InlineAttemptScope::new(facts);
        let mut attempts = self.attempts();
        attempts.retain(|earlier| earlier.scope.alive() != Alive::Nothing);
        attempts.push(ScopeOfCode {
            scope: attempt.run_scope(),
            cancel_grace,
        });
        attempt
    }

    /// The scopes of the code of the wake-up that can hold work.
    fn scopes(&self) -> Vec<ScopeOfCode> {
        let mut scopes = vec![self.own.clone()];
        scopes.extend(self.attempts().iter().cloned());
        scopes
    }

    /// Ends the work that the code of the wake-up left, and waits until it
    /// ended, or until it did not stop after its cancel rounds. Call it after
    /// the end of the body, when no call of the body runs. A later call gives
    /// the same at once.
    #[compiled_once]
    pub async fn rounds_over(&self) {
        let () = *self.rounds_over.get_or_init(|| self.end_left_work()).await;
    }

    async fn end_left_work(&self) {
        let scopes = self.scopes();
        let ends = scopes.iter().map(|code| {
            let time = LeftWorkTime {
                grace: code.cancel_grace,
                grace_ends_by: self.graces_end_by,
                later_rounds_by: self.later_rounds_by,
            };
            let end = code.scope.end_left_work(time, &self.stop);
            Box::pin(async move {
                let _ended_or_stuck: RoundsEnd = end.await;
            }) as End<'_>
        });
        each_ended(ends.collect()).await;
    }

    /// Waits until nothing of the wake-up is alive: the work of its body, and
    /// the work that each of its inline attempts left ([`Self::rounds_over`]).
    ///
    /// The wait has no bound of its own. The host of the wake-up has one: it
    /// reports a wake-up that does not end as stuck, and the worker kills the
    /// child.
    pub async fn all_ended(&self) {
        self.rounds_over().await;
        for code in self.scopes() {
            code.scope.wait_all_ended().await;
        }
    }
}

type End<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

/// Runs `ends` beside each other, and waits until each of them ended.
async fn each_ended(mut ends: Vec<End<'_>>) {
    std::future::poll_fn(|cx| {
        ends.retain_mut(|end| end.as_mut().poll(cx).is_pending());
        match ends.is_empty() {
            true => Poll::Ready(()),
            false => Poll::Pending,
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use tokio::task::JoinHandle;

    use super::*;
    use crate::host::running_body::run_work::{
        current_run, run_cancel_state, run_task_attempt, HostWork, HostWorkRefused, RunCancelState,
    };
    use perennial_core_model::core::task::TaskAttemptRefused;
    use perennial_core_model::events::{AttemptNumber, MaxRetries};

    const GRACE: Duration = Duration::from_secs(5);
    /// How long host code goes on after the cancel round that it obeys.
    const LAST_WORK: Duration = Duration::from_secs(1);
    /// Longer than the cancel rounds after the grace.
    const ROUNDS: Duration = Duration::from_secs(1);
    /// The time of the wake-ups: longer than each grace and each piece of code.
    const TIME_LIMIT: Duration = Duration::from_secs(60);

    fn scope_with(stop: &CancellationToken) -> WakeUpBodyScope {
        let time = WakeUpTime {
            left: TIME_LIMIT,
            cancel_grace: GRACE,
        };
        WakeUpBodyScope::new(Uuid::from_u128(1), time, stop.clone())
    }

    fn wake_up_scope() -> WakeUpBodyScope {
        scope_with(&CancellationToken::new())
    }

    fn attempt_facts() -> TaskAttempt {
        let task_id = Uuid::new_v4();
        TaskAttempt::new(
            task_id,
            task_id,
            AttemptNumber::SMALLEST,
            MaxRetries::SMALLEST,
        )
    }

    /// A piece of host code of the scope that the caller runs in.
    fn host_code() -> HostWork {
        current_run()
            .expect("the caller is code of a scope")
            .register_host_work("host code")
            .expect("the scope takes work")
    }

    /// Runs `code` on the host. It obeys the cancel round after the first
    /// `ignored` ones, goes on for [`LAST_WORK`] and ends. Gives the time from
    /// now to the round that it obeyed.
    fn ends_after_rounds(code: HostWork, ignored: u32) -> JoinHandle<Duration> {
        let started = Instant::now();
        tokio::spawn(async move {
            let _rounds = code.stop_round_after(ignored).await;
            let obeyed = started.elapsed();
            tokio::time::sleep(LAST_WORK).await;
            code.end();
            obeyed
        })
    }

    async fn obeyed_at(host: JoinHandle<Duration>) -> Duration {
        host.await.expect("the host code ends")
    }

    #[tokio::test]
    async fn the_code_of_a_wake_up_takes_work_and_is_no_attempt() {
        let wake_up = wake_up_scope();
        let body = async {
            host_code().end();
            (run_task_attempt(), run_cancel_state())
        };
        let (facts, cancel) = wake_up.run_body(body).await;
        assert_eq!(facts, Err(TaskAttemptRefused::NotInARun));
        assert_eq!(cancel, RunCancelState::NotRequested);
    }

    #[tokio::test]
    async fn an_inline_step_inside_a_body_has_its_own_facts_and_the_body_has_none_after_it() {
        let wake_up = wake_up_scope();
        let facts = attempt_facts();
        let body = async {
            let before = run_task_attempt();
            let attempt = wake_up.attempt(facts.clone(), GRACE);
            let inside = attempt.run_body(async { run_task_attempt() }).await;
            (before, inside, run_task_attempt())
        };
        let read = wake_up.run_body(body).await;
        let none = Err(TaskAttemptRefused::NotInARun);
        assert_eq!(read, (none.clone(), Ok(facts), none));
    }

    #[tokio::test]
    async fn a_wake_up_with_no_work_is_over_at_once_and_takes_no_new_work() {
        let wake_up = wake_up_scope();
        let body = async { current_run().expect("the body is code of the wake-up") };
        let handle = wake_up.run_body(body).await;
        tokio::select! {
            biased;
            () = wake_up.all_ended() => {}
            () = std::future::ready(()) => panic!("the wake-up waits for nothing"),
        }
        assert_eq!(
            handle.register_host_work("late").err(),
            Some(HostWorkRefused::RunEnded)
        );
    }

    /// A call of the context runs on a task of its own, and a step body in it
    /// enters its work into the wake-up. The end of the call stops nothing.
    #[tokio::test(start_paused = true)]
    async fn work_of_a_call_is_work_of_the_wake_up() {
        let wake_up = wake_up_scope();
        let code = tokio::spawn(wake_up.run_call(async { host_code() }))
            .await
            .expect("the call ends");
        wake_up.run_body(async {}).await;
        assert_eq!(code.stop_rounds(), 0, "the call ended by itself");
        let ended_at = Instant::now();
        let host = ends_after_rounds(code, 0);
        wake_up.all_ended().await;
        assert!(ended_at.elapsed() >= GRACE + LAST_WORK);
        assert!(obeyed_at(host).await >= GRACE);
    }

    /// The work of a body that ended by itself has the cancel grace, and new
    /// work that it starts in that time belongs to the wake-up too.
    #[tokio::test(start_paused = true)]
    async fn work_that_ends_in_its_grace_is_not_asked_to_stop() {
        let wake_up = wake_up_scope();
        let body = async { (current_run().expect("the code of a wake-up"), host_code()) };
        let (handle, first) = wake_up.run_body(body).await;
        let ended_at = Instant::now();
        let host = tokio::spawn(async move {
            tokio::time::sleep(LAST_WORK).await;
            let second = handle
                .register_host_work("next part")
                .expect("the scope takes work in the grace");
            let rounds = first.stop_rounds();
            first.end();
            tokio::time::sleep(LAST_WORK).await;
            rounds + second.stop_rounds()
        });
        wake_up.all_ended().await;
        assert!((LAST_WORK * 2..GRACE).contains(&ended_at.elapsed()));
        assert_eq!(host.await.expect("the host code ends"), 0);
    }

    /// Work that goes on is asked after the grace. The work of a body that was
    /// stopped, and the work of a wake-up that is stopped, is asked at once.
    #[tokio::test(start_paused = true)]
    async fn left_work_is_asked_after_the_grace_or_at_the_stop() {
        #[derive(Debug, Clone, Copy)]
        enum Stop {
            Nothing,
            OfTheBody,
            OfTheWakeUpInTheGrace,
        }
        const IN_THE_GRACE: Duration = Duration::from_secs(2);
        for (stop, asked_after) in [
            (Stop::Nothing, GRACE),
            (Stop::OfTheBody, Duration::ZERO),
            (Stop::OfTheWakeUpInTheGrace, IN_THE_GRACE),
        ] {
            let token = CancellationToken::new();
            let wake_up = scope_with(&token);
            let code = wake_up.run_body(async { host_code() }).await;
            let ended_at = Instant::now();
            let host = ends_after_rounds(code, 0);
            match stop {
                Stop::Nothing => {}
                Stop::OfTheBody => wake_up.body_was_stopped(),
                Stop::OfTheWakeUpInTheGrace => {
                    let _stops = tokio::spawn(async move {
                        tokio::time::sleep(IN_THE_GRACE).await;
                        token.cancel();
                    });
                }
            }
            wake_up.all_ended().await;
            assert!(ended_at.elapsed() >= asked_after + LAST_WORK, "{stop:?}");
            let obeyed = obeyed_at(host).await;
            assert!(
                (asked_after..asked_after + LAST_WORK).contains(&obeyed),
                "{stop:?}: asked after {obeyed:?}"
            );
        }
    }

    /// Work that ignores the cancel of a stopped body is asked again after the
    /// grace.
    #[tokio::test(start_paused = true)]
    async fn work_that_ignores_the_first_cancel_is_asked_again_after_the_grace() {
        let wake_up = wake_up_scope();
        let code = wake_up.run_body(async { host_code() }).await;
        wake_up.body_was_stopped();
        let host = ends_after_rounds(code, 1);
        wake_up.all_ended().await;
        assert!(obeyed_at(host).await >= GRACE);
    }

    /// Work that never stops: the rounds are over, and the wake-up is not.
    #[tokio::test(start_paused = true)]
    async fn the_rounds_of_work_that_does_not_stop_are_over_and_the_wake_up_waits_for_it() {
        let wake_up = wake_up_scope();
        let code = wake_up.run_body(async { host_code() }).await;
        let ended_at = Instant::now();
        wake_up.rounds_over().await;
        assert!((GRACE..GRACE + ROUNDS).contains(&ended_at.elapsed()));
        assert!(code.stop_rounds() > 1, "the work was asked again");
        wake_up.rounds_over().await;
        assert!(
            ended_at.elapsed() < GRACE + ROUNDS,
            "a second wait gives no second grace"
        );
        let over = wake_up.all_ended();
        tokio::pin!(over);
        assert!(
            tokio::time::timeout(GRACE * 10, &mut over).await.is_err(),
            "the wake-up is over while its work runs"
        );
        code.end();
        over.await;
    }

    /// The grace of a task is longer than the time of the wake-up. The work that
    /// an inline step of it left obeys its first cancel: it is asked so early that
    /// the wake-up is over before its time limit.
    #[tokio::test(start_paused = true)]
    async fn a_grace_that_is_longer_than_the_wake_up_ends_before_its_time_limit() {
        let wake_up = wake_up_scope();
        let started = Instant::now();
        let body = async {
            let attempt = wake_up.attempt(attempt_facts(), TIME_LIMIT * 2);
            attempt.run_body(async { host_code() }).await
        };
        let code = wake_up.run_body(body).await;
        let _host = tokio::spawn(async move {
            let _rounds = code.stop_round_after(0).await;
            code.end();
        });
        wake_up.all_ended().await;
        assert!((TIME_LIMIT - ROUNDS..TIME_LIMIT).contains(&started.elapsed()));
    }

    /// Work that never stops, of a body that ended shortly before the time limit.
    /// After a return its rounds are over at the time limit. After a stop they are
    /// over while the engine still has the time to write an end.
    #[tokio::test(start_paused = true)]
    async fn the_rounds_after_a_late_end_are_over_before_the_host_gives_up() {
        const SHORTLY: Duration = Duration::from_secs(1);
        for (is_stopped, over_by) in [
            (false, TIME_LIMIT),
            (true, TIME_LIMIT + GRACE - END_WRITE_TIME),
        ] {
            let wake_up = wake_up_scope();
            let started = Instant::now();
            let body = async {
                tokio::time::sleep(TIME_LIMIT - SHORTLY).await;
                host_code()
            };
            let code = wake_up.run_body(body).await;
            if is_stopped {
                wake_up.body_was_stopped();
            }
            wake_up.rounds_over().await;
            let over = started.elapsed();
            assert!(
                over <= over_by + STUCK_REPORT_DELAY / 10,
                "stopped: {is_stopped}: the rounds are over after {over:?}"
            );
            assert!(code.stop_rounds() > 1, "the work was asked again");
        }
    }

    /// The attempts of three inline steps left work. The wake-up is over after
    /// that work too, and the graces run beside each other.
    #[tokio::test(start_paused = true)]
    async fn a_wake_up_is_over_after_the_work_that_its_inline_attempts_left() {
        let wake_up = wake_up_scope();
        let body = async {
            let mut left = Vec::new();
            for _step in 0..3 {
                let attempt = wake_up.attempt(attempt_facts(), GRACE);
                left.push(attempt.run_body(async { host_code() }).await);
            }
            left
        };
        let left = wake_up.run_body(body).await;
        let ended_at = Instant::now();
        let hosts: Vec<_> = left
            .into_iter()
            .map(|code| ends_after_rounds(code, 0))
            .collect();
        wake_up.all_ended().await;
        let over = ended_at.elapsed();
        assert!(
            (GRACE + LAST_WORK..GRACE * 2).contains(&over),
            "the graces do not run beside each other: {over:?}"
        );
        for host in hosts {
            let obeyed = obeyed_at(host).await;
            assert!(obeyed >= GRACE, "asked after {obeyed:?}");
        }
    }

    /// The grace of the work of an inline step counts from the end of that
    /// step, also when the wake-up goes on for longer.
    #[tokio::test(start_paused = true)]
    async fn the_grace_of_the_work_of_an_inline_step_counts_from_the_end_of_the_step() {
        let wake_up = wake_up_scope();
        let body = async {
            let attempt = wake_up.attempt(attempt_facts(), GRACE);
            let code = attempt.run_body(async { host_code() }).await;
            tokio::time::sleep(GRACE * 2).await;
            code
        };
        let code = wake_up.run_body(body).await;
        let host = ends_after_rounds(code, 0);
        wake_up.all_ended().await;
        let obeyed = obeyed_at(host).await;
        assert!(obeyed < LAST_WORK, "asked {obeyed:?} after the wake-up");
    }

    /// A body runs many steps: the wake-up keeps the scopes of the attempts that
    /// left work, and of no other one.
    #[tokio::test]
    async fn an_attempt_that_left_nothing_is_not_kept() {
        let wake_up = wake_up_scope();
        let with_work = wake_up.attempt(attempt_facts(), GRACE);
        let code = with_work.run_body(async { host_code() }).await;
        for _step in 0..5 {
            let attempt = wake_up.attempt(attempt_facts(), GRACE);
            attempt.run_body(async {}).await;
        }
        assert_eq!(
            wake_up.attempts().len(),
            2,
            "the attempt with work, and the last one"
        );
        code.end();
    }
}
