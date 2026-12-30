//! One order of a pair: the sessions run on a fresh copy of the pair's
//! database, each stops at its step gate before each statement, and the
//! controller makes one move at a time.
//!
//! After each move the controller settles: it waits until every session is
//! at a gate, has ended, is frozen, or waits for a lock. A wait is read from
//! the server (`pg_blocking_pids` of the session's connection) after the last
//! arrival or end of the order, so a session that a commit set free is never
//! taken for a waiting one. When no session is at a gate and every running
//! session waits, the controller reads the wait-for graph of the sessions (a
//! cycle is a finding) and waits a bounded time for a change: the server's
//! deadlock timeout, or its idle-in-transaction timeout for a frozen session.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::task::{Id as TaskId, JoinError, JoinSet};
use tokio::time::Instant;
use tokio_postgres::Client;

use super::super::harness::BLOCKED_POLL_INTERVAL;
use super::walk::{default_move, AtGate, Choice, Move, Previous};
use super::Pair;
use perennial_core_db::db::step_gate::{with_step_gate, SessionIndex, StepArrival, StepGate};
use perennial_core_db::db::{BEGIN_STATEMENT_NAME, COMMIT_STATEMENT_NAME, ROLLBACK_STATEMENT_NAME};

/// How a session of an order ended.
#[derive(Debug)]
#[expect(
    dead_code,
    reason = "the text of a failed check prints the value of each variant"
)]
pub(super) enum SessionEnd<O> {
    /// The path returned.
    Returned(O),
    /// The path panicked: the panic text.
    Panicked(String),
    /// The explorer stopped it before its end.
    Stopped(StopPlace),
    /// The session was not part of this order (a run of another session alone).
    NotRun,
}

/// Where the explorer stopped a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StopPlace {
    /// Before its first statement.
    BeforeFirstStatement,
    /// At its gate before this statement.
    AtGateBefore(&'static str),
    /// Frozen at its gate before this statement.
    FrozenBefore(&'static str),
    /// While this statement ran or waited for a lock.
    In(&'static str),
}

/// The statement that a running session sends now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Released {
    /// None yet: the session runs before its first gate.
    NotYet,
    /// The statement released last, on the connection of this process id.
    Statement {
        statement: &'static str,
        backend_pid: i32,
    },
}

/// One session that waits for a lock, with what it waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Waiter {
    pub(super) session: SessionIndex,
    pub(super) released: Released,
    /// The sessions that hold or wait ahead for the lock.
    pub(super) behind_sessions: Vec<SessionIndex>,
    /// The blocking process ids that belong to no session of the order.
    pub(super) behind_others: Vec<i32>,
}

/// A finding of one order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum OrderFinding {
    /// Each session of the cycle waits for a lock that the next one holds:
    /// the statement that each one waits in.
    WaitCycle(Vec<(SessionIndex, &'static str)>),
    /// No session was at a gate, each running session waited for a lock, and
    /// nothing changed within the blocked bound.
    Stuck(Vec<Waiter>),
    /// A running session neither reached its next gate, ended, nor waited
    /// for a lock within the step bound.
    StepBoundPassed {
        session: SessionIndex,
        released: Released,
    },
}

/// Why an order stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum OrderStop {
    /// No session runs any more: each one ended or stays frozen.
    Settled,
    /// A finding left the order with no move ([`OrderFinding::Stuck`],
    /// [`OrderFinding::StepBoundPassed`]).
    AtFinding,
    /// The order did not see the replayed choice `at_choice`: it saw these
    /// gates and this previous release.
    Diverged {
        at_choice: usize,
        at_gates: Vec<AtGate>,
        previous: Previous,
    },
}

/// The sessions that run in one order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Sessions {
    All,
    Alone(SessionIndex),
}

/// The time bounds of one order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct OrderBounds {
    /// The longest wait for a running session to reach its next gate, end,
    /// or wait for a lock.
    pub(super) step: Duration,
    /// The longest wait for a change when no session is at a gate and each
    /// running session waits for a lock.
    pub(super) blocked: Duration,
}

/// What one order did.
#[derive(Debug)]
pub(super) struct OrderRun<O> {
    pub(super) choices: Vec<Choice>,
    pub(super) ends: Vec<SessionEnd<O>>,
    pub(super) findings: Vec<OrderFinding>,
    pub(super) stop: OrderStop,
    /// The statements that each session sent, in order.
    pub(super) steps: Vec<Vec<&'static str>>,
}

/// Runs one order of `pair` on the database at `url`: the sessions of
/// `sessions`, the moves of `replay`, then the default rule. `observer` is
/// a connection to the same database, outside every session.
pub(super) async fn run_order<P: Pair>(
    pair: &P,
    url: &str,
    observer: &Client,
    sessions: Sessions,
    replay: &[Choice],
    bounds: OrderBounds,
) -> OrderRun<P::Outcome> {
    let mut controller = Controller::start(pair, url, sessions);
    let stop = controller.drive(observer, replay, bounds).await;
    controller.finish(stop).await
}

/// A session's wait at its gate.
#[derive(Debug)]
struct GateWait {
    statement: &'static str,
    backend_pid: i32,
    release: oneshot::Sender<()>,
}

/// What the last read of the server says of a running session.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Observed {
    /// No read since the last arrival or end of the order.
    NotSince,
    /// Its connection waited for no lock.
    Moving,
    /// Its connection waited for a lock that these process ids hold or wait
    /// for ahead of it.
    Waiting(Vec<i32>),
}

#[derive(Debug)]
struct RunningSession {
    released: Released,
    observed: Observed,
}

#[derive(Debug)]
enum Slot<O> {
    NotRun,
    Running(RunningSession),
    AtGate(GateWait),
    Frozen(GateWait),
    Ended(SessionEnd<O>),
}

/// What woke the controller.
enum Wake<O> {
    Arrived(StepArrival),
    Joined(Result<(TaskId, O), JoinError>),
    PollDue,
}

/// Whether the state changed during a blocked wait.
enum Change {
    Seen,
    NoneWithinBound,
}

struct Controller<O> {
    slots: Vec<Slot<O>>,
    /// Every connection that each session sent a statement on.
    pids: Vec<BTreeSet<i32>>,
    arrivals: mpsc::Receiver<StepArrival>,
    tasks: JoinSet<O>,
    task_sessions: HashMap<TaskId, SessionIndex>,
    open_transactions: BTreeSet<i32>,
    last_released: Option<SessionIndex>,
    choices: Vec<Choice>,
    findings: Vec<OrderFinding>,
    steps: Vec<Vec<&'static str>>,
}

impl<O: std::fmt::Debug + Send + 'static> Controller<O> {
    fn start<P: Pair<Outcome = O>>(pair: &P, url: &str, sessions: Sessions) -> Self {
        let count = pair.session_names().len();
        let (sender, arrivals) = mpsc::channel(count.max(1));
        let mut tasks = JoinSet::new();
        let mut task_sessions = HashMap::new();
        let mut slots = Vec::with_capacity(count);
        for index in 0..count {
            let session = SessionIndex(index);
            let runs = match sessions {
                Sessions::All => true,
                Sessions::Alone(alone) => alone == session,
            };
            if !runs {
                slots.push(Slot::NotRun);
                continue;
            }
            let gate = StepGate::new(session, sender.clone());
            let handle = tasks.spawn(with_step_gate(gate, pair.run_session(session, url)));
            let _first = task_sessions.insert(handle.id(), session);
            slots.push(Slot::Running(RunningSession {
                released: Released::NotYet,
                observed: Observed::NotSince,
            }));
        }
        Self {
            slots,
            pids: vec![BTreeSet::new(); count],
            arrivals,
            tasks,
            task_sessions,
            open_transactions: BTreeSet::new(),
            last_released: None,
            choices: Vec::new(),
            findings: Vec::new(),
            steps: vec![Vec::new(); count],
        }
    }

    /// Makes moves until no session runs, a finding stops the order, or a
    /// replayed choice is not seen.
    async fn drive(
        &mut self,
        observer: &Client,
        replay: &[Choice],
        bounds: OrderBounds,
    ) -> OrderStop {
        loop {
            if let Some(finding) = self.settle(observer, bounds.step).await {
                self.findings.push(finding);
                return OrderStop::AtFinding;
            }
            let at_gates = self.at_gates();
            let previous = self.previous();
            if at_gates.is_empty() {
                if !self.any_running() {
                    return OrderStop::Settled;
                }
                self.note_wait_cycle();
                match self.wait_for_change(observer, bounds.blocked).await {
                    Change::Seen => continue,
                    Change::NoneWithinBound => {
                        self.findings.push(OrderFinding::Stuck(self.waiters()));
                        return OrderStop::AtFinding;
                    }
                }
            }
            let at_choice = self.choices.len();
            let chosen = match replay.get(at_choice) {
                Some(expected)
                    if expected.at_gates == at_gates && expected.previous == previous =>
                {
                    expected.chosen
                }
                Some(_) => {
                    return OrderStop::Diverged {
                        at_choice,
                        at_gates,
                        previous,
                    }
                }
                None => default_move(&at_gates, previous)
                    .expect("the default rule has a move when a session waits at its gate"),
            };
            self.make(chosen);
            self.choices.push(Choice {
                at_gates,
                previous,
                chosen,
            });
        }
    }

    /// Waits until each running session waits for a lock, read after the last
    /// arrival or end. A running session past `bound` is a finding.
    async fn settle(&mut self, observer: &Client, bound: Duration) -> Option<OrderFinding> {
        let started = Instant::now();
        while !self.quiet() {
            if started.elapsed() > bound {
                return Some(self.step_bound_finding());
            }
            self.wake(observer).await;
        }
        None
    }

    /// Waits for an arrival, an end, or the next read of the lock waits.
    async fn wake(&mut self, observer: &Client) {
        let has_tasks = !self.tasks.is_empty();
        let wake = tokio::select! {
            biased;
            Some(arrival) = self.arrivals.recv() => Wake::Arrived(arrival),
            Some(joined) = self.tasks.join_next_with_id(), if has_tasks => Wake::Joined(joined),
            () = tokio::time::sleep(BLOCKED_POLL_INTERVAL) => Wake::PollDue,
        };
        match wake {
            Wake::Arrived(arrival) => self.on_arrival(arrival),
            Wake::Joined(joined) => self.on_joined(joined),
            Wake::PollDue => self.observe(observer).await,
        }
    }

    /// Each running session waits for a lock, read after the last event.
    fn quiet(&self) -> bool {
        self.slots.iter().all(|slot| match slot {
            Slot::Running(running) => matches!(running.observed, Observed::Waiting(_)),
            Slot::NotRun | Slot::AtGate(_) | Slot::Frozen(_) | Slot::Ended(_) => true,
        })
    }

    fn any_running(&self) -> bool {
        self.slots
            .iter()
            .any(|slot| matches!(slot, Slot::Running(_)))
    }

    /// Waits up to `bound` for a change while no session is at a gate and
    /// each running session waits for a lock.
    async fn wait_for_change(&mut self, observer: &Client, bound: Duration) -> Change {
        let started = Instant::now();
        while started.elapsed() <= bound {
            self.wake(observer).await;
            if !self.quiet() || !self.at_gates().is_empty() || !self.any_running() {
                return Change::Seen;
            }
        }
        Change::NoneWithinBound
    }

    /// Reads the lock waits of the running sessions' connections.
    async fn observe(&mut self, observer: &Client) {
        let pids: Vec<i32> = self
            .slots
            .iter()
            .filter_map(|slot| match slot {
                Slot::Running(RunningSession {
                    released: Released::Statement { backend_pid, .. },
                    ..
                }) => Some(*backend_pid),
                Slot::Running(_)
                | Slot::NotRun
                | Slot::AtGate(_)
                | Slot::Frozen(_)
                | Slot::Ended(_) => None,
            })
            .collect();
        let waits = read_lock_waits(observer, &pids).await;
        for slot in &mut self.slots {
            let Slot::Running(running) = slot else {
                continue;
            };
            running.observed = match running.released {
                Released::Statement { backend_pid, .. } => match waits.get(&backend_pid) {
                    Some(blockers) => Observed::Waiting(blockers.clone()),
                    None => Observed::Moving,
                },
                Released::NotYet => Observed::Moving,
            };
        }
    }

    /// Every read of the lock waits is old after an arrival or an end.
    fn forget_observations(&mut self) {
        for slot in &mut self.slots {
            if let Slot::Running(running) = slot {
                running.observed = Observed::NotSince;
            }
        }
    }

    fn on_arrival(&mut self, arrival: StepArrival) {
        let index = arrival.session.0;
        match &self.slots[index] {
            Slot::Running(_) => {}
            other @ (Slot::NotRun | Slot::AtGate(_) | Slot::Frozen(_) | Slot::Ended(_)) => panic!(
                "session {index} arrived before `{}` while it was {other:?}: a path that sends \
                 two statements at once is out of the explorer's model",
                arrival.statement
            ),
        }
        let _new = self.pids[index].insert(arrival.backend_pid);
        self.slots[index] = Slot::AtGate(GateWait {
            statement: arrival.statement,
            backend_pid: arrival.backend_pid,
            release: arrival.release,
        });
        self.forget_observations();
    }

    fn on_joined(&mut self, joined: Result<(TaskId, O), JoinError>) {
        let (id, end) = match joined {
            Ok((id, outcome)) => (id, SessionEnd::Returned(outcome)),
            Err(error) if error.is_panic() => (error.id(), SessionEnd::Panicked(panic_text(error))),
            Err(error) => panic!("a session task was cancelled while the order ran: {error}"),
        };
        let session = self.session_of(id);
        match &self.slots[session.0] {
            Slot::Running(_) => {}
            other @ (Slot::NotRun | Slot::AtGate(_) | Slot::Frozen(_) | Slot::Ended(_)) => {
                panic!("session {} ended while it was {other:?}", session.0)
            }
        }
        self.slots[session.0] = Slot::Ended(end);
        self.forget_observations();
    }

    fn session_of(&self, id: TaskId) -> SessionIndex {
        *self
            .task_sessions
            .get(&id)
            .unwrap_or_else(|| panic!("task {id} is no session of the order"))
    }

    fn at_gates(&self) -> Vec<AtGate> {
        self.slots
            .iter()
            .enumerate()
            .filter_map(|(index, slot)| match slot {
                Slot::AtGate(gate) => Some(AtGate {
                    session: SessionIndex(index),
                    statement: gate.statement,
                    in_transaction: self.open_transactions.contains(&gate.backend_pid),
                }),
                Slot::NotRun | Slot::Running(_) | Slot::Frozen(_) | Slot::Ended(_) => None,
            })
            .collect()
    }

    fn previous(&self) -> Previous {
        match self.last_released {
            None => Previous::NoRelease,
            Some(session) => match self.slots[session.0] {
                Slot::AtGate(_) => Previous::Waiting(session),
                Slot::NotRun | Slot::Running(_) | Slot::Frozen(_) | Slot::Ended(_) => {
                    Previous::NotWaiting
                }
            },
        }
    }

    /// Releases or freezes the session of `chosen`, which waits at its gate.
    fn make(&mut self, chosen: Move) {
        let index = chosen.session().0;
        let gate = match std::mem::replace(&mut self.slots[index], Slot::NotRun) {
            Slot::AtGate(gate) => gate,
            other @ (Slot::NotRun | Slot::Running(_) | Slot::Frozen(_) | Slot::Ended(_)) => {
                panic!("move {chosen:?} on session {index}, which was {other:?}")
            }
        };
        match chosen {
            Move::Freeze(_) => self.slots[index] = Slot::Frozen(gate),
            Move::Release(session) => {
                self.track_transaction(gate.statement, gate.backend_pid);
                self.steps[index].push(gate.statement);
                if gate.release.send(()).is_err() {
                    panic!("session {index} left its gate before `{}`", gate.statement);
                }
                self.slots[index] = Slot::Running(RunningSession {
                    released: Released::Statement {
                        statement: gate.statement,
                        backend_pid: gate.backend_pid,
                    },
                    observed: Observed::NotSince,
                });
                self.last_released = Some(session);
            }
        }
    }

    /// A released `BEGIN` opens a transaction on its connection; a released
    /// `COMMIT` or `ROLLBACK` ends it.
    fn track_transaction(&mut self, statement: &'static str, backend_pid: i32) {
        match statement {
            BEGIN_STATEMENT_NAME => {
                let _new = self.open_transactions.insert(backend_pid);
            }
            COMMIT_STATEMENT_NAME | ROLLBACK_STATEMENT_NAME => {
                let _was_open = self.open_transactions.remove(&backend_pid);
            }
            _other_statement => {}
        }
    }

    /// The running sessions that wait for a lock, each with the sessions
    /// and other processes that it waits behind.
    fn waiters(&self) -> Vec<Waiter> {
        let mut waiters = Vec::new();
        for (index, slot) in self.slots.iter().enumerate() {
            let Slot::Running(RunningSession {
                released,
                observed: Observed::Waiting(blockers),
            }) = slot
            else {
                continue;
            };
            let behind_sessions: Vec<SessionIndex> = (0..self.slots.len())
                .filter(|&other| other != index)
                .filter(|&other| blockers.iter().any(|pid| self.pids[other].contains(pid)))
                .map(SessionIndex)
                .collect();
            let behind_others = blockers
                .iter()
                .copied()
                .filter(|pid| !self.pids.iter().any(|used| used.contains(pid)))
                .collect();
            waiters.push(Waiter {
                session: SessionIndex(index),
                released: *released,
                behind_sessions,
                behind_others,
            });
        }
        waiters
    }

    /// Records a cycle of the wait-for graph of the waiting sessions, once
    /// per order.
    fn note_wait_cycle(&mut self) {
        let waiters = self.waiters();
        let Some(cycle) = find_cycle(&waiters) else {
            return;
        };
        let finding = OrderFinding::WaitCycle(
            cycle
                .iter()
                .map(|session| (*session, released_statement(&waiters, *session)))
                .collect(),
        );
        if !self.findings.contains(&finding) {
            self.findings.push(finding);
        }
    }

    fn step_bound_finding(&self) -> OrderFinding {
        let (session, released) = self
            .slots
            .iter()
            .enumerate()
            .find_map(|(index, slot)| match slot {
                Slot::Running(running) if !matches!(running.observed, Observed::Waiting(_)) => {
                    Some((SessionIndex(index), running.released))
                }
                Slot::Running(_)
                | Slot::NotRun
                | Slot::AtGate(_)
                | Slot::Frozen(_)
                | Slot::Ended(_) => None,
            })
            .expect("a step bound passes only while a session runs");
        OrderFinding::StepBoundPassed { session, released }
    }

    /// Stops every session that still runs or waits, and gives each
    /// session's end.
    async fn finish(mut self, stop: OrderStop) -> OrderRun<O> {
        self.tasks.abort_all();
        while let Some(joined) = self.tasks.join_next_with_id().await {
            let (id, end) = match joined {
                Ok((id, outcome)) => (id, Joined::Returned(outcome)),
                Err(error) if error.is_panic() => (error.id(), Joined::Panicked(panic_text(error))),
                Err(error) => (error.id(), Joined::Cancelled),
            };
            let session = self.session_of(id);
            let end = match end {
                Joined::Returned(outcome) => SessionEnd::Returned(outcome),
                Joined::Panicked(text) => SessionEnd::Panicked(text),
                Joined::Cancelled => SessionEnd::Stopped(stop_place(&self.slots[session.0])),
            };
            self.slots[session.0] = Slot::Ended(end);
        }
        let ends = self
            .slots
            .into_iter()
            .map(|slot| match slot {
                Slot::Ended(end) => end,
                Slot::NotRun => SessionEnd::NotRun,
                other @ (Slot::Running(_) | Slot::AtGate(_) | Slot::Frozen(_)) => {
                    panic!("a session has no end after its task ended: {other:?}")
                }
            })
            .collect();
        OrderRun {
            choices: self.choices,
            ends,
            findings: self.findings,
            stop,
            steps: self.steps,
        }
    }
}

/// How a session task ended when the order stopped.
enum Joined<O> {
    Returned(O),
    Panicked(String),
    /// The abort of the order ended it.
    Cancelled,
}

/// Where a session was when the explorer stopped it.
fn stop_place<O: std::fmt::Debug>(slot: &Slot<O>) -> StopPlace {
    match slot {
        Slot::AtGate(gate) => StopPlace::AtGateBefore(gate.statement),
        Slot::Frozen(gate) => StopPlace::FrozenBefore(gate.statement),
        Slot::Running(RunningSession {
            released: Released::Statement { statement, .. },
            ..
        }) => StopPlace::In(statement),
        Slot::Running(RunningSession {
            released: Released::NotYet,
            ..
        }) => StopPlace::BeforeFirstStatement,
        Slot::NotRun | Slot::Ended(_) => {
            panic!("a session that was not running was stopped: {slot:?}")
        }
    }
}

fn released_statement(waiters: &[Waiter], session: SessionIndex) -> &'static str {
    match waiters.iter().find(|waiter| waiter.session == session) {
        Some(Waiter {
            released: Released::Statement { statement, .. },
            ..
        }) => statement,
        Some(Waiter {
            released: Released::NotYet,
            ..
        })
        | None => panic!("session {} waits with no released statement", session.0),
    }
}

/// A cycle of the wait-for graph of `waiters` (an edge from a session to
/// each waiting session that it waits behind), in wait order from its lowest
/// session, or none. Each path is at most as long as the waiters (two or
/// three). Pure.
fn find_cycle(waiters: &[Waiter]) -> Option<Vec<SessionIndex>> {
    let edges = |session: SessionIndex| -> Vec<SessionIndex> {
        waiters
            .iter()
            .find(|waiter| waiter.session == session)
            .map(|waiter| {
                waiter
                    .behind_sessions
                    .iter()
                    .copied()
                    .filter(|behind| waiters.iter().any(|other| other.session == *behind))
                    .collect()
            })
            .unwrap_or_default()
    };
    let mut starts: Vec<SessionIndex> = waiters.iter().map(|waiter| waiter.session).collect();
    starts.sort();
    for start in starts {
        let mut paths = vec![vec![start]];
        while let Some(path) = paths.pop() {
            let last = *path.last().expect("a path starts with its session");
            for next in edges(last) {
                if next == start {
                    return Some(path);
                }
                if !path.contains(&next) && path.len() < waiters.len() {
                    let mut longer = path.clone();
                    longer.push(next);
                    paths.push(longer);
                }
            }
        }
    }
    None
}

/// The connections of `pids` that wait for a lock, each with the process
/// ids that block it (`pg_blocking_pids`).
async fn read_lock_waits(observer: &Client, pids: &[i32]) -> HashMap<i32, Vec<i32>> {
    if pids.is_empty() {
        return HashMap::new();
    }
    let rows = observer
        .query(
            "SELECT t.pid, pg_blocking_pids(t.pid) FROM unnest($1::int4[]) AS t(pid)",
            &[&pids],
        )
        .await
        .unwrap_or_else(|error| panic!("read the lock waits of the sessions: {error}"));
    rows.iter()
        .filter_map(|row| {
            let pid: i32 = row.get(0);
            let blockers: Vec<i32> = row.get(1);
            (!blockers.is_empty()).then_some((pid, blockers))
        })
        .collect()
}

/// The text of a session task's panic.
fn panic_text(error: JoinError) -> String {
    let payload = error.into_panic();
    match (
        payload.downcast_ref::<String>(),
        payload.downcast_ref::<&str>(),
    ) {
        (Some(text), _) => text.clone(),
        (None, Some(text)) => (*text).to_owned(),
        (None, None) => "a panic with no text".to_owned(),
    }
}
