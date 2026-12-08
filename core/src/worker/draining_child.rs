//! Three-state draining child process FSM enforcing `max_drain_time` and the
//! kill-without-exit lease bound.
//!
//! Observable states match `horsies_worker_states.child_states`:
//! 1. [`DrainingChildState::Serving`] (`ChildState::Serving = 1`): accepts new
//!    seat dispatches up to `seats_per_process`.
//! 2. [`DrainingChildState::Draining`] (`ChildState::Draining = 2`): entered as
//!    soon as any seat occupant becomes stuck after its cancel rounds. Accepts
//!    zero new dispatches, requests a replacement child, lets healthy
//!    co-tenants finish cleanly, handles overlapping stuck occupants without
//!    extending the original `max_drain_time` deadline, and kills the process
//!    group as soon as only stuck occupants remain OR `max_drain_time` elapses.
//! 3. [`DrainingChildState::KilledExitNotSeen`] (`ChildState::Killed = 3`):
//!    entered if `SIGKILL` is not reaped within `CHILD_KILL_WAIT`. Stops
//!    sending seat occupant lease frames, marks seats down, and holds claims
//!    until either exit is observed or `last_lease_sent_at + lease_release_bound`
//!    elapses (zero concurrent execution with a stuck body).

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use uuid::Uuid;

use crate::broker::registries::ExecutionMode;
use crate::catalog::ChildProcessExitKind;
use crate::core::defaults::CHILD_KILL_WAIT_MS;
use crate::core::lifecycle::ExitFacts;
use crate::worker::probation::{
    classify_child_exit, ChildExitTrigger, ChildOccupantFacts, ChildProcessIncidentDraft,
    ProbationVerdict,
};
use crate::worker::worker_state::{ChildMode, ChildState, MAX_CHILD_OCCUPANTS};

/// Validated configuration for one [`DrainingChildFsm`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainingChildConfig {
    pub execution_mode: ExecutionMode,
    /// Number of concurrent seats hosted by this child process (`1..=1000`).
    pub seats_per_process: usize,
    /// Required upper bound from first stuck occupant until forced `SIGKILL`.
    pub max_drain_time: Duration,
    /// Wait after `SIGKILL` before entering `KilledExitNotSeen` (default 5 s).
    pub child_kill_wait: Duration,
    /// Seat-occupant lease safety window (`T_self + T_kill + T_margin`) waited
    /// from the last lease frame before releasing unseen-exit occupants.
    pub lease_release_bound: Duration,
}

/// Validation failure constructing [`DrainingChildConfig`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DrainingChildConfigError {
    #[error("seats_per_process must be in 1..={MAX_CHILD_OCCUPANTS}, got {got}")]
    SeatsOutOfRange { got: usize },
    #[error("max_drain_time must be greater than zero")]
    ZeroMaxDrainTime,
    #[error("child_kill_wait must be greater than zero")]
    ZeroChildKillWait,
    #[error("lease_release_bound must be greater than zero")]
    ZeroLeaseReleaseBound,
}

impl DrainingChildConfig {
    /// Construct and validate a [`DrainingChildConfig`].
    pub fn new(
        execution_mode: ExecutionMode,
        seats_per_process: usize,
        max_drain_time: Duration,
        lease_release_bound: Duration,
    ) -> Result<Self, DrainingChildConfigError> {
        let max_seats = usize::try_from(MAX_CHILD_OCCUPANTS).unwrap_or(1_000);
        if seats_per_process == 0 || seats_per_process > max_seats {
            return Err(DrainingChildConfigError::SeatsOutOfRange {
                got: seats_per_process,
            });
        }
        if max_drain_time.is_zero() {
            return Err(DrainingChildConfigError::ZeroMaxDrainTime);
        }
        if lease_release_bound.is_zero() {
            return Err(DrainingChildConfigError::ZeroLeaseReleaseBound);
        }
        Ok(Self {
            execution_mode,
            seats_per_process,
            max_drain_time,
            child_kill_wait: Duration::from_millis(CHILD_KILL_WAIT_MS),
            lease_release_bound,
        })
    }

    /// Override `child_kill_wait` (must be greater than zero).
    pub fn with_child_kill_wait(
        mut self,
        child_kill_wait: Duration,
    ) -> Result<Self, DrainingChildConfigError> {
        if child_kill_wait.is_zero() {
            return Err(DrainingChildConfigError::ZeroChildKillWait);
        }
        self.child_kill_wait = child_kill_wait;
        Ok(self)
    }
}

/// Why the draining child escalated to forced `SIGKILL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainKillTrigger {
    /// All healthy co-tenants finished; only stuck occupants remained.
    OnlyStuckRemain,
    /// `max_drain_time` elapsed while healthy co-tenants were still running.
    MaxDrainTimeElapsed,
}

/// Observable 3-state phase of the child process FSM.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainingChildState {
    /// State 1 (`SERVING`): accepting dispatches up to `seats_per_process`.
    Serving,
    /// State 2 (`DRAINING`): closed to new dispatches; draining co-tenants until
    /// only stuck occupants remain or `deadline` (`started_at + max_drain_time`).
    Draining {
        started_at: Instant,
        deadline: Instant,
        kill_sent_at: Option<Instant>,
        kill_trigger: Option<DrainKillTrigger>,
    },
    /// State 3 (`KILLED_EXIT_NOT_SEEN`): `SIGKILL` was not reaped within
    /// `child_kill_wait`; lease frames stopped; claims held until `release_ready_at`.
    KilledExitNotSeen {
        kill_sent_at: Instant,
        not_seen_at: Instant,
        release_ready_at: Instant,
        kill_trigger: DrainKillTrigger,
        released: bool,
    },
}

impl DrainingChildState {
    /// Maps the FSM state to its closed `horsies_worker_states.child_states` code.
    pub const fn child_state_code(self) -> ChildState {
        match self {
            Self::Serving => ChildState::Serving,
            Self::Draining { .. } => ChildState::Draining,
            Self::KilledExitNotSeen { .. } => ChildState::Killed,
        }
    }
}

/// Refusal when attempting to place a new occupant on a child process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DispatchRefused {
    #[error("child process is draining and accepts no new dispatches")]
    ChildDraining,
    #[error("child process was killed with exit not seen and accepts no new dispatches")]
    ChildKilledExitNotSeen,
    #[error("child process has no free seats")]
    NoFreeSeats,
    #[error("occupant {task_run_id} is already tracked on this child process")]
    DuplicateOccupant { task_run_id: Uuid },
}

/// Lookup error when an occupant operation references an unknown `task_run_id`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("occupant {task_run_id} is not active on this child process")]
pub struct OccupantNotFound {
    pub task_run_id: Uuid,
}

/// Side-effect directives emitted by [`DrainingChildFsm`] transitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DrainingAction {
    /// Spawn a replacement shared child process while this one drains.
    SpawnReplacement,
    /// Send `SIGKILL` to this child's process group immediately.
    KillChild { trigger: DrainKillTrigger },
    /// Child drained completely with zero forced kills (stuck occupant finished before kill).
    DrainCompletedCleanly { drain_elapsed: Duration },
    /// `CHILD_KILL_WAIT` elapsed without observing exit; stop lease frames and wait
    /// until `release_ready_at` (or observed exit).
    EnterKilledExitNotSeen { release_ready_at: Instant },
    /// Child exited or lease bound elapsed: emit final verdicts for all remaining occupants.
    EmitVerdicts {
        verdicts: Vec<ProbationVerdict>,
        incident: Option<ChildProcessIncidentDraft>,
        forced_stop: bool,
        kill_trigger: Option<DrainKillTrigger>,
    },
}

/// Telemetry & worker-snapshot view projected from [`DrainingChildFsm`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChildDrainTelemetry {
    pub pid: i32,
    pub mode: ChildMode,
    pub state: ChildState,
    pub occupants: i16,
    pub stuck: i16,
    pub seats_down: usize,
    pub occupants_done: u64,
    pub drain_elapsed: Option<Duration>,
    pub forced_stop: bool,
}

/// Pure, monotonic-clock 3-state draining child FSM enforcing `max_drain_time`.
#[derive(Debug, Clone)]
pub struct DrainingChildFsm {
    config: DrainingChildConfig,
    state: DrainingChildState,
    occupants: BTreeMap<Uuid, ChildOccupantFacts>,
    occupants_done: u64,
    last_lease_sent_at: Instant,
    forced_stop: bool,
}

impl DrainingChildFsm {
    /// Creates a new child process FSM in [`DrainingChildState::Serving`].
    pub fn new(config: DrainingChildConfig, booted_at: Instant) -> Self {
        Self {
            config,
            state: DrainingChildState::Serving,
            occupants: BTreeMap::new(),
            occupants_done: 0,
            last_lease_sent_at: booted_at,
            forced_stop: false,
        }
    }

    pub const fn config(&self) -> DrainingChildConfig {
        self.config
    }

    pub const fn state(&self) -> DrainingChildState {
        self.state
    }

    pub const fn child_state_code(&self) -> ChildState {
        self.state.child_state_code()
    }

    pub const fn occupants_done(&self) -> u64 {
        self.occupants_done
    }

    pub fn active_occupants(&self) -> usize {
        self.occupants.len()
    }

    pub fn stuck_count(&self) -> usize {
        self.occupants.values().filter(|o| o.is_stuck).count()
    }

    pub fn non_stuck_count(&self) -> usize {
        self.occupants.values().filter(|o| !o.is_stuck).count()
    }

    /// Whether the child currently accepts new dispatches (only `Serving` with free seats).
    pub fn can_accept_dispatch(&self) -> bool {
        matches!(self.state, DrainingChildState::Serving)
            && self.occupants.len() < self.config.seats_per_process
    }

    /// Whether the parent should continue sending seat-occupant lease frames.
    /// Lease frames stop as soon as `SIGKILL` is sent or exit is unseen.
    pub const fn should_send_lease(&self) -> bool {
        match self.state {
            DrainingChildState::Serving => true,
            DrainingChildState::Draining { kill_sent_at, .. } => kill_sent_at.is_none(),
            DrainingChildState::KilledExitNotSeen { .. } => false,
        }
    }

    /// Records that a seat-occupant lease frame was sent at `now` (ignored once
    /// lease sending has stopped).
    pub fn record_lease_sent(&mut self, now: Instant) {
        if self.should_send_lease() {
            self.last_lease_sent_at = now;
        }
    }

    /// Places a new seat occupant onto this child. Refused once draining or killed.
    pub fn place_occupant(&mut self, occupant: ChildOccupantFacts) -> Result<(), DispatchRefused> {
        match self.state {
            DrainingChildState::Serving => {}
            DrainingChildState::Draining { .. } => return Err(DispatchRefused::ChildDraining),
            DrainingChildState::KilledExitNotSeen { .. } => {
                return Err(DispatchRefused::ChildKilledExitNotSeen);
            }
        }
        if self.occupants.contains_key(&occupant.task_run_id) {
            return Err(DispatchRefused::DuplicateOccupant {
                task_run_id: occupant.task_run_id,
            });
        }
        if self.occupants.len() >= self.config.seats_per_process {
            return Err(DispatchRefused::NoFreeSeats);
        }
        self.occupants.insert(occupant.task_run_id, occupant);
        Ok(())
    }

    /// Updates `own_timeout_passed` on an active occupant (used when a neighbour's
    /// own timeout expires prior to a forced `max_drain_time` kill).
    pub fn mark_occupant_timeout_passed(
        &mut self,
        task_run_id: Uuid,
    ) -> Result<(), OccupantNotFound> {
        let Some(occ) = self.occupants.get_mut(&task_run_id) else {
            return Err(OccupantNotFound { task_run_id });
        };
        occ.own_timeout_passed = true;
        Ok(())
    }

    /// Marks an active occupant as stuck after its cancel rounds failed to stop it.
    ///
    /// Transitions `Serving -> Draining` (requesting a replacement child) and
    /// immediately escalates to `KillChild(OnlyStuckRemain)` if zero healthy
    /// co-tenants remain. Overlapping stuck occupants do NOT extend `deadline`.
    pub fn mark_occupant_stuck(
        &mut self,
        task_run_id: Uuid,
        now: Instant,
    ) -> Result<Vec<DrainingAction>, OccupantNotFound> {
        let Some(occ) = self.occupants.get_mut(&task_run_id) else {
            return Err(OccupantNotFound { task_run_id });
        };
        occ.is_stuck = true;

        let mut actions = Vec::new();
        match self.state {
            DrainingChildState::Serving => {
                let deadline = now + self.config.max_drain_time;
                self.state = DrainingChildState::Draining {
                    started_at: now,
                    deadline,
                    kill_sent_at: None,
                    kill_trigger: None,
                };
                actions.push(DrainingAction::SpawnReplacement);
            }
            DrainingChildState::Draining { .. } | DrainingChildState::KilledExitNotSeen { .. } => {}
        }

        if let DrainingChildState::Draining {
            started_at,
            deadline,
            kill_sent_at: None,
            ..
        } = self.state
        {
            if self.non_stuck_count() == 0 {
                self.state = DrainingChildState::Draining {
                    started_at,
                    deadline,
                    kill_sent_at: Some(now),
                    kill_trigger: Some(DrainKillTrigger::OnlyStuckRemain),
                };
                self.forced_stop = true;
                actions.push(DrainingAction::KillChild {
                    trigger: DrainKillTrigger::OnlyStuckRemain,
                });
            }
        }

        Ok(actions)
    }

    /// Completes and removes a seat occupant cleanly.
    ///
    /// If the child is draining and this was the last healthy co-tenant,
    /// escalates immediately to `KillChild(OnlyStuckRemain)` without waiting
    /// for the rest of `max_drain_time`.
    pub fn complete_occupant(
        &mut self,
        task_run_id: Uuid,
        now: Instant,
    ) -> Result<Vec<DrainingAction>, OccupantNotFound> {
        if self.occupants.remove(&task_run_id).is_none() {
            return Err(OccupantNotFound { task_run_id });
        }
        self.occupants_done = self.occupants_done.saturating_add(1);

        let mut actions = Vec::new();
        if let DrainingChildState::Draining {
            started_at,
            deadline,
            kill_sent_at: None,
            ..
        } = self.state
        {
            if self.occupants.is_empty() {
                actions.push(DrainingAction::DrainCompletedCleanly {
                    drain_elapsed: now.saturating_duration_since(started_at),
                });
            } else if self.non_stuck_count() == 0 {
                self.state = DrainingChildState::Draining {
                    started_at,
                    deadline,
                    kill_sent_at: Some(now),
                    kill_trigger: Some(DrainKillTrigger::OnlyStuckRemain),
                };
                self.forced_stop = true;
                actions.push(DrainingAction::KillChild {
                    trigger: DrainKillTrigger::OnlyStuckRemain,
                });
            }
        }

        Ok(actions)
    }

    /// Next monotonic instant at which [`Self::tick`] will perform a state
    /// transition (`max_drain_time`, `child_kill_wait`, or `release_ready_at`).
    pub fn next_deadline(&self) -> Option<Instant> {
        match self.state {
            DrainingChildState::Serving => None,
            DrainingChildState::Draining {
                deadline,
                kill_sent_at: None,
                ..
            } => Some(deadline),
            DrainingChildState::Draining {
                kill_sent_at: Some(sent),
                ..
            } => Some(sent + self.config.child_kill_wait),
            DrainingChildState::KilledExitNotSeen {
                release_ready_at,
                released: false,
                ..
            } => Some(release_ready_at),
            DrainingChildState::KilledExitNotSeen { released: true, .. } => None,
        }
    }

    /// Advances time-driven transitions at monotonic instant `now`.
    pub fn tick(&mut self, now: Instant) -> Vec<DrainingAction> {
        let mut actions = Vec::new();
        match self.state {
            DrainingChildState::Serving => {}
            DrainingChildState::Draining {
                started_at,
                deadline,
                kill_sent_at: None,
                ..
            } if now >= deadline => {
                let trigger = if self.non_stuck_count() == 0 {
                    DrainKillTrigger::OnlyStuckRemain
                } else {
                    DrainKillTrigger::MaxDrainTimeElapsed
                };
                self.state = DrainingChildState::Draining {
                    started_at,
                    deadline,
                    kill_sent_at: Some(now),
                    kill_trigger: Some(trigger),
                };
                self.forced_stop = true;
                actions.push(DrainingAction::KillChild { trigger });
            }
            DrainingChildState::Draining {
                kill_sent_at: Some(sent),
                kill_trigger,
                ..
            } if now >= sent + self.config.child_kill_wait => {
                let trigger = kill_trigger.unwrap_or(DrainKillTrigger::MaxDrainTimeElapsed);
                let release_ready_at = self.last_lease_sent_at + self.config.lease_release_bound;
                self.state = DrainingChildState::KilledExitNotSeen {
                    kill_sent_at: sent,
                    not_seen_at: now,
                    release_ready_at,
                    kill_trigger: trigger,
                    released: false,
                };
                actions.push(DrainingAction::EnterKilledExitNotSeen { release_ready_at });
            }
            DrainingChildState::KilledExitNotSeen {
                kill_sent_at,
                not_seen_at,
                release_ready_at,
                kill_trigger,
                released: false,
            } if now >= release_ready_at => {
                self.state = DrainingChildState::KilledExitNotSeen {
                    kill_sent_at,
                    not_seen_at,
                    release_ready_at,
                    kill_trigger,
                    released: true,
                };
                let remaining: Vec<ChildOccupantFacts> = self.occupants.values().cloned().collect();
                self.occupants.clear();
                let not_seen_exit = ExitFacts {
                    kind: ChildProcessExitKind::NotSeen,
                    value: None,
                };
                let cls = classify_child_exit(
                    self.config.execution_mode,
                    self.occupants_done,
                    ChildExitTrigger::DrainingKill {
                        exit_facts: not_seen_exit,
                    },
                    &remaining,
                );
                actions.push(DrainingAction::EmitVerdicts {
                    verdicts: cls.verdicts,
                    incident: cls.incident,
                    forced_stop: true,
                    kill_trigger: Some(kill_trigger),
                });
            }
            DrainingChildState::Draining { .. } | DrainingChildState::KilledExitNotSeen { .. } => {}
        }
        actions
    }

    /// Handles observed child process termination in any state, producing exact
    /// verdicts for every remaining occupant.
    pub fn on_child_exit(&mut self, exit_facts: ExitFacts) -> Vec<DrainingAction> {
        let remaining: Vec<ChildOccupantFacts> = self.occupants.values().cloned().collect();
        self.occupants.clear();
        if remaining.is_empty() {
            return Vec::new();
        }

        let (trigger, forced_stop, kill_trigger) = match self.state {
            DrainingChildState::Draining {
                kill_sent_at: Some(_),
                kill_trigger,
                ..
            } => (
                ChildExitTrigger::DrainingKill { exit_facts },
                true,
                kill_trigger,
            ),
            DrainingChildState::KilledExitNotSeen {
                kill_trigger,
                released: false,
                ..
            } => (
                ChildExitTrigger::DrainingKill { exit_facts },
                true,
                Some(kill_trigger),
            ),
            DrainingChildState::KilledExitNotSeen { released: true, .. } => {
                return Vec::new();
            }
            DrainingChildState::Serving
            | DrainingChildState::Draining {
                kill_sent_at: None, ..
            } => (
                ChildExitTrigger::UnexpectedDeath { exit_facts },
                false,
                None,
            ),
        };

        let cls = classify_child_exit(
            self.config.execution_mode,
            self.occupants_done,
            trigger,
            &remaining,
        );
        vec![DrainingAction::EmitVerdicts {
            verdicts: cls.verdicts,
            incident: cls.incident,
            forced_stop,
            kill_trigger,
        }]
    }

    /// Projects live telemetry and `horsies_worker_states` snapshot columns.
    pub fn telemetry(&self, pid: i32, now: Instant) -> ChildDrainTelemetry {
        let mode = match self.config.execution_mode {
            ExecutionMode::Isolated => ChildMode::Isolated,
            ExecutionMode::SharedAsync => ChildMode::SharedAsync,
            ExecutionMode::SharedThread => ChildMode::SharedThread,
        };
        let seats_down = match self.state {
            DrainingChildState::Serving => 0,
            DrainingChildState::Draining { .. } | DrainingChildState::KilledExitNotSeen { .. } => {
                self.config.seats_per_process
            }
        };
        let drain_elapsed = match self.state {
            DrainingChildState::Serving => None,
            DrainingChildState::Draining { started_at, .. } => {
                Some(now.saturating_duration_since(started_at))
            }
            DrainingChildState::KilledExitNotSeen { kill_sent_at, .. } => {
                Some(now.saturating_duration_since(kill_sent_at))
            }
        };
        ChildDrainTelemetry {
            pid,
            mode,
            state: self.state.child_state_code(),
            occupants: i16::try_from(self.occupants.len()).unwrap_or(MAX_CHILD_OCCUPANTS),
            stuck: i16::try_from(self.stuck_count()).unwrap_or(MAX_CHILD_OCCUPANTS),
            seats_down,
            occupants_done: self.occupants_done,
            drain_elapsed,
            forced_stop: self.forced_stop,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{BuiltInCode, SeatEndCode};

    fn occ(id: u128, name: &str) -> ChildOccupantFacts {
        ChildOccupantFacts {
            task_run_id: Uuid::from_u128(id),
            task_name_id: id as i32,
            task_name: name.to_owned(),
            attempt: 1,
            max_attempts: 3,
            current_suspect_count: 0,
            is_stuck: false,
            is_stop_requested: false,
            own_timeout_passed: false,
        }
    }

    fn test_config() -> DrainingChildConfig {
        DrainingChildConfig::new(
            ExecutionMode::SharedAsync,
            4,
            Duration::from_secs(10),
            Duration::from_secs(30),
        )
        .unwrap()
        .with_child_kill_wait(Duration::from_secs(5))
        .unwrap()
    }

    #[test]
    fn normal_drain_blocks_new_dispatches_and_kills_once_only_stuck_remain() {
        let t0 = Instant::now();
        let mut fsm = DrainingChildFsm::new(test_config(), t0);
        assert_eq!(fsm.child_state_code(), ChildState::Serving);
        assert!(fsm.can_accept_dispatch());

        let stuck_a = occ(1, "stuck_a");
        let healthy_b = occ(2, "healthy_b");
        fsm.place_occupant(stuck_a.clone()).unwrap();
        fsm.place_occupant(healthy_b.clone()).unwrap();

        // Occupant 1 becomes stuck at t0 + 1s -> Draining, replacement requested, no new dispatches.
        let t1 = t0 + Duration::from_secs(1);
        let actions = fsm.mark_occupant_stuck(stuck_a.task_run_id, t1).unwrap();
        assert_eq!(actions, vec![DrainingAction::SpawnReplacement]);
        assert_eq!(fsm.child_state_code(), ChildState::Draining);
        assert!(!fsm.can_accept_dispatch());
        assert!(fsm.should_send_lease());
        assert_eq!(
            fsm.place_occupant(occ(3, "new_c")),
            Err(DispatchRefused::ChildDraining)
        );
        assert_eq!(fsm.next_deadline(), Some(t1 + Duration::from_secs(10)));

        // Healthy occupant 2 finishes cleanly at t0 + 3s -> only stuck remain -> immediate SIGKILL!
        let t3 = t0 + Duration::from_secs(3);
        let actions = fsm.complete_occupant(healthy_b.task_run_id, t3).unwrap();
        assert_eq!(
            actions,
            vec![DrainingAction::KillChild {
                trigger: DrainKillTrigger::OnlyStuckRemain,
            }]
        );
        assert!(!fsm.should_send_lease());

        // Child exits on SIGKILL -> stuck_a is blamed (code 14), no incident row.
        let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap();
        let exit_actions = fsm.on_child_exit(sigkill);
        assert_eq!(exit_actions.len(), 1);
        match &exit_actions[0] {
            DrainingAction::EmitVerdicts {
                verdicts,
                incident,
                forced_stop,
                kill_trigger,
            } => {
                assert!(incident.is_none());
                assert!(*forced_stop);
                assert_eq!(*kill_trigger, Some(DrainKillTrigger::OnlyStuckRemain));
                assert_eq!(verdicts.len(), 1);
                assert_eq!(verdicts[0].task_run_id, stuck_a.task_run_id);
                assert_eq!(verdicts[0].seat_end, SeatEndCode::StuckChildKilled);
                assert_eq!(verdicts[0].built_in_code, BuiltInCode::TaskStuck);
                assert!(verdicts[0].blamed);
                assert!(verdicts[0].routing.uses_isolated_route());
            }
            other => panic!("expected EmitVerdicts, got {other:?}"),
        }
    }

    #[test]
    fn max_drain_time_forces_kill_with_overlapping_stuck_and_neighbour_codes() {
        let t0 = Instant::now();
        let mut fsm = DrainingChildFsm::new(test_config(), t0);
        let stuck_1 = occ(1, "stuck_1");
        let stuck_2 = occ(2, "stuck_2");
        let slow_healthy = occ(3, "slow_healthy");
        let timed_out_healthy = occ(4, "timed_out_healthy");

        for o in [&stuck_1, &stuck_2, &slow_healthy, &timed_out_healthy] {
            fsm.place_occupant(o.clone()).unwrap();
        }

        // First stuck at t1 sets deadline = t1 + 10s.
        let t1 = t0 + Duration::from_secs(1);
        assert_eq!(
            fsm.mark_occupant_stuck(stuck_1.task_run_id, t1).unwrap(),
            vec![DrainingAction::SpawnReplacement]
        );

        // Second overlapping stuck at t5 does NOT extend deadline beyond t1 + 10s.
        let t5 = t0 + Duration::from_secs(5);
        assert!(fsm
            .mark_occupant_stuck(stuck_2.task_run_id, t5)
            .unwrap()
            .is_empty());
        assert_eq!(fsm.next_deadline(), Some(t1 + Duration::from_secs(10)));
        assert_eq!(fsm.stuck_count(), 2);

        // Occupant 4's own timeout passes before max_drain_time.
        fsm.mark_occupant_timeout_passed(timed_out_healthy.task_run_id)
            .unwrap();

        // Tick at t1 + 9s -> still draining.
        assert!(fsm.tick(t1 + Duration::from_secs(9)).is_empty());

        // Tick at t1 + 10s -> forced kill (MaxDrainTimeElapsed).
        let t_kill = t1 + Duration::from_secs(10);
        assert_eq!(
            fsm.tick(t_kill),
            vec![DrainingAction::KillChild {
                trigger: DrainKillTrigger::MaxDrainTimeElapsed,
            }]
        );

        // Exit seen -> stuck_1 & stuck_2 blamed (14); slow_healthy neighbour (21); timed_out_healthy timeout (9).
        let sigkill = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(9)).unwrap();
        let exit_actions = fsm.on_child_exit(sigkill);
        match &exit_actions[0] {
            DrainingAction::EmitVerdicts {
                verdicts,
                forced_stop,
                kill_trigger,
                ..
            } => {
                assert!(*forced_stop);
                assert_eq!(*kill_trigger, Some(DrainKillTrigger::MaxDrainTimeElapsed));
                assert_eq!(verdicts.len(), 4);
                assert_eq!(verdicts[0].seat_end, SeatEndCode::StuckChildKilled);
                assert!(verdicts[0].blamed);
                assert_eq!(verdicts[1].seat_end, SeatEndCode::StuckChildKilled);
                assert!(verdicts[1].blamed);
                assert_eq!(
                    verdicts[2].seat_end,
                    SeatEndCode::KilledAsNeighbourOfStuckOccupant
                );
                assert_eq!(verdicts[2].built_in_code, BuiltInCode::NeighbourStuck);
                assert!(!verdicts[2].blamed);
                assert_eq!(verdicts[3].seat_end, SeatEndCode::TimeLimitAloneInOwnCode);
                assert_eq!(verdicts[3].built_in_code, BuiltInCode::TaskTimeout);
                assert!(!verdicts[3].blamed);
            }
            other => panic!("expected EmitVerdicts, got {other:?}"),
        }
    }

    #[test]
    fn third_state_killed_exit_not_seen_holds_claims_until_lease_bound_elapses() {
        let t0 = Instant::now();
        let mut fsm = DrainingChildFsm::new(test_config(), t0);
        let stuck = occ(1, "stuck_only");
        fsm.place_occupant(stuck.clone()).unwrap();

        let t2 = t0 + Duration::from_secs(2);
        fsm.record_lease_sent(t2);

        // Only occupant becomes stuck at t2 -> immediate kill!
        let actions = fsm.mark_occupant_stuck(stuck.task_run_id, t2).unwrap();
        assert_eq!(
            actions,
            vec![
                DrainingAction::SpawnReplacement,
                DrainingAction::KillChild {
                    trigger: DrainKillTrigger::OnlyStuckRemain,
                }
            ]
        );
        assert!(!fsm.should_send_lease());

        // CHILD_KILL_WAIT (5s) elapses without exit -> enters state 3 (KilledExitNotSeen).
        let t_not_seen = t2 + Duration::from_secs(5);
        let not_seen_actions = fsm.tick(t_not_seen);
        let expected_release_at = t2 + Duration::from_secs(30);
        assert_eq!(
            not_seen_actions,
            vec![DrainingAction::EnterKilledExitNotSeen {
                release_ready_at: expected_release_at,
            }]
        );
        assert_eq!(fsm.child_state_code(), ChildState::Killed);
        assert_eq!(
            fsm.place_occupant(occ(9, "blocked")),
            Err(DispatchRefused::ChildKilledExitNotSeen)
        );
        let snap = fsm.telemetry(4321, t_not_seen);
        assert_eq!(snap.state, ChildState::Killed);
        assert_eq!(snap.seats_down, 4);
        assert_eq!(snap.stuck, 1);
        assert!(snap.forced_stop);

        // Before lease_release_bound: claims are STILL held (zero concurrent execution).
        assert!(fsm
            .tick(expected_release_at - Duration::from_secs(1))
            .is_empty());

        // At lease_release_bound: verdicts emitted with exit_kind = NotSeen (5).
        let release_actions = fsm.tick(expected_release_at);
        assert_eq!(release_actions.len(), 1);
        match &release_actions[0] {
            DrainingAction::EmitVerdicts {
                verdicts,
                forced_stop,
                ..
            } => {
                assert!(*forced_stop);
                assert_eq!(verdicts.len(), 1);
                assert_eq!(verdicts[0].seat_end, SeatEndCode::StuckChildKilled);
                assert_eq!(verdicts[0].exit_facts.kind, ChildProcessExitKind::NotSeen);
                assert_eq!(verdicts[0].exit_facts.value, None);
            }
            other => panic!("expected EmitVerdicts, got {other:?}"),
        }
        assert_eq!(fsm.next_deadline(), None);
    }

    #[test]
    fn unexpected_death_while_draining_blames_stuck_and_makes_co_tenants_suspects() {
        let t0 = Instant::now();
        let mut fsm = DrainingChildFsm::new(test_config(), t0);
        let stuck = occ(1, "stuck");
        let a = occ(2, "co_a");
        let b = occ(3, "co_b");
        for o in [&stuck, &a, &b] {
            fsm.place_occupant(o.clone()).unwrap();
        }
        let _ = fsm.mark_occupant_stuck(stuck.task_run_id, t0).unwrap();

        // Child crashes on its own (SIGSEGV) while draining before kill was sent!
        let sigsegv = ExitFacts::new(ChildProcessExitKind::OsSignal, Some(11)).unwrap();
        let actions = fsm.on_child_exit(sigsegv);
        match &actions[0] {
            DrainingAction::EmitVerdicts {
                verdicts,
                incident,
                forced_stop,
                ..
            } => {
                assert!(!*forced_stop);
                assert_eq!(verdicts.len(), 3);
                assert_eq!(verdicts[0].seat_end, SeatEndCode::StuckChildKilled);
                assert!(verdicts[0].blamed);
                assert_eq!(
                    verdicts[1].seat_end,
                    SeatEndCode::LostWithSharedChildProcess
                );
                assert!(!verdicts[1].blamed);
                assert_eq!(
                    verdicts[2].seat_end,
                    SeatEndCode::LostWithSharedChildProcess
                );
                assert!(!verdicts[2].blamed);
                let inc = incident
                    .as_ref()
                    .expect("2 non-stuck co-tenants emit incident");
                assert_eq!(inc.suspect_count, 2);
            }
            other => panic!("expected EmitVerdicts, got {other:?}"),
        }
    }
}
