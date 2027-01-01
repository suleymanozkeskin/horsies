//! The exit of a child that held seat occupants with no end of their own:
//! the one report that a pool gives for it, with every such occupant.
//!
//! A pool answers each occupant of the exit with
//! [`AttemptEnd::LostWithChild`](super::AttemptEnd::LostWithChild): its
//! share of one [`ChildExitReport`]. The worker settles the report once
//! ([`ChildExitReport::settle_once`]), so the child incident record and the
//! probation of every occupant come from one classification of the exit
//! ([`crate::worker::probation::classify_child_exit`]). An occupant whose
//! run ended by its own facts (a body that returned, a lost claim) is not
//! an occupant of the exit: its slot answers it with its own end.
//!
//! A wake-up on a seat of the child is an occupant too
//! ([`WakeUpSlotOccupant`]): its pool answers it with its share of the same
//! report ([`WakeUpExitShare`]), and the one settlement of the exit writes
//! its end ([`WakeUpSettlement`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use tokio::sync::OnceCell;
use uuid::Uuid;

use super::dispatch::{Settlement, LOST_CHILD_REASON_PREFIX};
use crate::worker::executor::protocol::FailureDetail;
use crate::worker::executor::supervisor::{ChildLost, LossCause, LossReading};
use crate::worker::probation::{AttemptStuck, ChildExitTrigger, WakeUpStuck};
use perennial_core_durable::durable::wake_up::FreshConfirmationOutcome;
use perennial_core_model::catalog::ChildProcessExitKind;
use perennial_core_model::core::lifecycle::ExitFacts;
use perennial_core_model::core::reported_work::BlockedWhere;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_store::workflow_engine::unbegun_wake_up::WakeUpReleaseOutcome;

/// One occupant of an exited child, as its slot saw it at the exit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotOccupant {
    pub task_run_id: Uuid,
    /// Whether the occupant was stuck, in its body or after the return.
    pub stuck: AttemptStuck,
    /// The worker sent the occupant the stop of a stop request.
    pub is_stop_requested: bool,
    /// The occupant's own timeout had passed at the exit.
    pub own_timeout_passed: bool,
}

/// One wake-up on a seat of an exited child, as its slot saw it at the
/// exit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WakeUpSlotOccupant {
    pub workflow_run_id: Uuid,
    /// Whether the wake-up was stuck (it did not stop within its cancel grace,
    /// or it passed the worker's bound of its time limit with no report), and
    /// what held it.
    pub stuck: WakeUpStuck,
    /// The wake-up's own time limit had passed at the exit.
    pub own_time_limit_passed: bool,
}

/// What the settlement of a child exit wrote for one wake-up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpSettlement {
    /// The release statement applied the verdict of the exit (the entry back
    /// to waiting on its route, or the run quarantined at its crash limit),
    /// or found nothing this claim held.
    Released(WakeUpReleaseOutcome),
    /// The wake-up died in a reused child (code 16): its entry stays
    /// claimed by this worker under `new_claim_generation`, to run alone in
    /// a fresh child.
    KeptForFreshConfirmation { new_claim_generation: i64 },
    /// The keep for the fresh confirmation found the run ended, the claim
    /// lost or the run absent: no wake-up is owed.
    NotKept(FreshConfirmationOutcome),
    /// The write failed: the entry stays claimed by this worker, and the
    /// reaper releases it once the worker is declared dead.
    NotWritten,
}

/// How the coordinator decided the end of an attempt that was lost with its
/// child: the seat end and the built-in code that the end row holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExitDecision {
    pub seat_end: perennial_core_model::catalog::SeatEndCode,
    pub error_code: perennial_core_model::catalog::BuiltInCode,
}

/// What the settlement of one child exit wrote, for each occupant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettledChildExit {
    pub ends: HashMap<Uuid, Settlement>,
    /// The end that the coordinator decided for each attempt occupant, by
    /// task run.
    pub decisions: HashMap<Uuid, ExitDecision>,
    /// The end written for each wake-up occupant, by workflow run.
    pub wake_up_ends: HashMap<Uuid, WakeUpSettlement>,
}

/// What the child reported about the blocked event loop that caused its kill.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockedLoopCause {
    pub blocked_micros: u64,
    pub location: BlockedWhere,
}

/// The exit of a child, with the occupants that it ended and the trigger
/// of the exit. Built once by the slot of the child; settled once by the
/// worker.
#[derive(Debug)]
pub struct ChildExitReport {
    pub execution_mode: ExecutionMode,
    /// The occupants that the child finished before the exit.
    pub occupants_done: u64,
    pub trigger: ChildExitTrigger,
    pub occupants: Vec<SlotOccupant>,
    /// The wake-ups on the seats of the child at the exit.
    pub wake_ups: Vec<WakeUpSlotOccupant>,
    /// What the worker saw of the loss of the child (its cause, its exit
    /// and a partial frame), stored as the error message of each
    /// occupant's end unless a more specific cause applies.
    pub loss: FailureDetail,
    /// Holder location and blocked duration when the child was killed for a
    /// blocked shared event loop.
    pub blocked_loop: Option<BlockedLoopCause>,
    settled: OnceCell<SettledChildExit>,
}

impl ChildExitReport {
    /// The report of an exit of a child of `execution_mode` that finished
    /// `occupants_done` occupants, ended by `trigger` and lost by `lost`,
    /// with the attempts `occupants` and the wake-ups `wake_ups`.
    pub fn new(
        execution_mode: ExecutionMode,
        occupants_done: u64,
        trigger: ChildExitTrigger,
        occupants: Vec<SlotOccupant>,
        wake_ups: Vec<WakeUpSlotOccupant>,
        lost: &ChildLost,
    ) -> Arc<ChildExitReport> {
        Self::new_with_blocked_loop(
            execution_mode,
            occupants_done,
            trigger,
            occupants,
            wake_ups,
            lost,
            None,
        )
    }

    /// As [`Self::new`], carrying the blocked-loop cause reported by a shared
    /// child when its event loop stalled.
    pub fn new_with_blocked_loop(
        execution_mode: ExecutionMode,
        occupants_done: u64,
        trigger: ChildExitTrigger,
        occupants: Vec<SlotOccupant>,
        wake_ups: Vec<WakeUpSlotOccupant>,
        lost: &ChildLost,
        blocked_loop: Option<BlockedLoopCause>,
    ) -> Arc<ChildExitReport> {
        Arc::new(ChildExitReport {
            execution_mode,
            occupants_done,
            trigger,
            occupants,
            wake_ups,
            loss: FailureDetail::cut(&format!("{LOST_CHILD_REASON_PREFIX}{lost}")),
            blocked_loop,
            settled: OnceCell::new(),
        })
    }

    /// The share of the wake-up of `workflow_run_id`, one of the wake-ups
    /// of `exit`.
    pub fn wake_up_share_of(exit: &Arc<ChildExitReport>, workflow_run_id: Uuid) -> WakeUpExitShare {
        WakeUpExitShare {
            exit: Arc::clone(exit),
            workflow_run_id,
        }
    }

    /// The share of `task_run_id`, one of the occupants of `exit`.
    pub fn share_of(exit: &Arc<ChildExitReport>, task_run_id: Uuid) -> ChildExitShare {
        ChildExitShare {
            exit: Arc::clone(exit),
            task_run_id,
        }
    }

    /// The settlement of this exit: `settle` runs once, for the first
    /// occupant that asks; every other occupant waits for it and reads the
    /// same settlement.
    pub async fn settle_once<F, Fut>(&self, settle: F) -> &SettledChildExit
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = SettledChildExit>,
    {
        self.settled.get_or_init(settle).await
    }
}

/// One occupant's share of a child exit: the report and the occupant.
#[derive(Debug, Clone)]
pub struct ChildExitShare {
    exit: Arc<ChildExitReport>,
    task_run_id: Uuid,
}

impl ChildExitShare {
    /// The exit that ended the occupant.
    pub fn exit(&self) -> &Arc<ChildExitReport> {
        &self.exit
    }

    /// The task run of the occupant.
    pub const fn task_run_id(&self) -> Uuid {
        self.task_run_id
    }
}

impl PartialEq for ChildExitShare {
    /// Two shares are equal when they are of the same report and occupant.
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.exit, &other.exit) && self.task_run_id == other.task_run_id
    }
}

impl Eq for ChildExitShare {}

/// One wake-up's share of a child exit: the report and the wake-up.
#[derive(Debug, Clone)]
pub struct WakeUpExitShare {
    exit: Arc<ChildExitReport>,
    workflow_run_id: Uuid,
}

impl WakeUpExitShare {
    /// The exit that ended the wake-up.
    pub fn exit(&self) -> &Arc<ChildExitReport> {
        &self.exit
    }

    /// The workflow run of the wake-up.
    pub const fn workflow_run_id(&self) -> Uuid {
        self.workflow_run_id
    }
}

impl PartialEq for WakeUpExitShare {
    /// Two shares are equal when they are of the same report and wake-up.
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.exit, &other.exit) && self.workflow_run_id == other.workflow_run_id
    }
}

impl Eq for WakeUpExitShare {}

/// The exit facts of a lost child: a protocol violation is its own exit
/// kind, with no value; every other loss is the exit that the spawner reaped,
/// or an exit that was not seen until the seat lease of the child ended.
/// Pure.
pub fn exit_facts_of(lost: &ChildLost) -> ExitFacts {
    match lost.cause {
        LossCause::ProtocolViolation | LossCause::ProtocolMismatch(_) => ExitFacts {
            kind: ChildProcessExitKind::ProtocolViolation,
            value: None,
        },
        LossCause::ChildDied
        | LossCause::ChannelLost
        | LossCause::KilledByParent
        | LossCause::SlotDefect
        | LossCause::SpawnerStopped => lost.exit.to_exit_facts(),
    }
}

/// The trigger of the exit of a lost child, for a loss that no named kill
/// of its slot caused. A child that ended itself is read by its exit
/// ([`LossReading`]): a lease end, a defect of Perennial before any body began
/// (a seat defect), a memory limit that it passed, or an unexplained death.
/// A frame that breaks the protocol is an unexplained death: a body can cause
/// it, and the worker cannot see whether one began, so it blames a lone run of
/// a fresh child. A frame of another protocol version is a seat defect: no
/// code of a run makes it. A slot defect is a seat defect; a kill of the worker
/// that its slot did not send (the liveness self-stop) and the end of the
/// spawner are the stop of the worker. Pure.
pub fn trigger_of_loss(lost: &ChildLost) -> ChildExitTrigger {
    let exit_facts = exit_facts_of(lost);
    match lost.cause {
        LossCause::ChildDied | LossCause::ChannelLost => match lost.exit.loss_reading() {
            LossReading::SeatLeaseExpired => ChildExitTrigger::SeatLeaseExpired { exit_facts },
            LossReading::DefectBeforeAnyBody => ChildExitTrigger::SeatDefect { exit_facts },
            LossReading::MemoryLimitPassed => ChildExitTrigger::MemoryLimitPassed { exit_facts },
            LossReading::Unexplained => ChildExitTrigger::UnexpectedDeath { exit_facts },
        },
        LossCause::ProtocolViolation => ChildExitTrigger::UnexpectedDeath { exit_facts },
        LossCause::ProtocolMismatch(_) => ChildExitTrigger::SeatDefect { exit_facts },
        LossCause::SlotDefect => ChildExitTrigger::SeatDefect { exit_facts },
        LossCause::KilledByParent | LossCause::SpawnerStopped => {
            ChildExitTrigger::WorkerShutdown { exit_facts }
        }
    }
}

/// The rule of the trigger of the exit of a lost isolated child. The slot
/// chooses it at the loss; the trigger is read from the loss that the
/// occupant ends with, whose exit can be seen later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LossTrigger {
    /// By the cause of the loss ([`trigger_of_loss`]).
    OfCause,
    /// The child no longer read its socket, and the worker killed it: an
    /// unexplained death.
    SocketNotRead,
    /// The worker killed the child for its stuck occupant.
    StuckOccupant,
}

impl LossTrigger {
    /// The trigger of the exit of the child lost by `lost`. Pure.
    pub fn of(self, lost: &ChildLost) -> ChildExitTrigger {
        match self {
            Self::OfCause => trigger_of_loss(lost),
            Self::SocketNotRead => ChildExitTrigger::UnexpectedDeath {
                exit_facts: exit_facts_of(lost),
            },
            Self::StuckOccupant => ChildExitTrigger::DrainingKill {
                exit_facts: exit_facts_of(lost),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::executor::protocol::{ProcessId, ReceivedProtocol};
    use crate::worker::executor::supervisor::{ChildExit, PartialFrame, ReapedExit};

    fn lost(cause: LossCause, exit: ChildExit) -> ChildLost {
        ChildLost {
            cause,
            exit,
            partial: PartialFrame::NoneAtHand,
            pid: ProcessId::new(42).expect("a pid"),
        }
    }

    /// A child that died by a signal is an unexplained death with the
    /// signal; one that exited with the seat occupant lease code is a lease
    /// end; a protocol violation is an unexplained death of its own exit kind,
    /// which blames a lone run of a fresh child; a frame of another protocol
    /// version and a slot defect are seat defects; a kill that the slot did not
    /// send is the stop of the worker.
    #[test]
    fn each_loss_cause_gives_the_trigger_of_its_row() {
        let signal = ChildExit::Reaped(ReapedExit::KilledBySignal(9));
        let died = trigger_of_loss(&lost(LossCause::ChildDied, signal));
        assert_eq!(
            died,
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: ExitFacts {
                    kind: ChildProcessExitKind::OsSignal,
                    value: Some(9),
                },
            }
        );
        let lease = ChildExit::Reaped(ReapedExit::ExitedWith(83));
        assert!(matches!(
            trigger_of_loss(&lost(LossCause::ChildDied, lease)),
            ChildExitTrigger::SeatLeaseExpired { .. }
        ));
        assert_eq!(
            trigger_of_loss(&lost(LossCause::ProtocolViolation, signal)),
            ChildExitTrigger::UnexpectedDeath {
                exit_facts: ExitFacts {
                    kind: ChildProcessExitKind::ProtocolViolation,
                    value: None,
                },
            }
        );
        assert!(matches!(
            trigger_of_loss(&lost(
                LossCause::ProtocolMismatch(ReceivedProtocol::NotNamed),
                signal
            )),
            ChildExitTrigger::SeatDefect { .. }
        ));
        assert!(matches!(
            trigger_of_loss(&lost(LossCause::SlotDefect, signal)),
            ChildExitTrigger::SeatDefect { .. }
        ));
        assert!(matches!(
            trigger_of_loss(&lost(LossCause::KilledByParent, signal)),
            ChildExitTrigger::WorkerShutdown { .. }
        ));
    }

    /// A child that ended itself with a code of the protocol is read by that
    /// code: a defect of Perennial before any body began (86) is a seat
    /// defect, the memory limit (81) is its own trigger, and a defect after a
    /// body began (80, 84, 72), a lost seat (85), an exit code outside the
    /// protocol and an exit that was not seen are unexplained deaths, which
    /// blame a lone run of a fresh child: its body can have caused them.
    #[test]
    fn a_child_that_ended_itself_is_read_by_its_exit_code() {
        let exited = |code| {
            trigger_of_loss(&lost(
                LossCause::ChildDied,
                ChildExit::Reaped(ReapedExit::ExitedWith(code)),
            ))
        };
        assert_eq!(
            exited(86),
            ChildExitTrigger::SeatDefect {
                exit_facts: ExitFacts {
                    kind: ChildProcessExitKind::ExitCode,
                    value: Some(86),
                },
            }
        );
        assert_eq!(
            exited(81),
            ChildExitTrigger::MemoryLimitPassed {
                exit_facts: ExitFacts {
                    kind: ChildProcessExitKind::ExitCode,
                    value: Some(81),
                },
            }
        );
        for unexplained in [80, 84, 72, 85, 1, 71] {
            assert!(
                matches!(
                    exited(unexplained),
                    ChildExitTrigger::UnexpectedDeath { .. }
                ),
                "exit code {unexplained}"
            );
        }
        assert!(matches!(
            trigger_of_loss(&lost(LossCause::ChannelLost, ChildExit::ExitUnknown)),
            ChildExitTrigger::UnexpectedDeath { .. }
        ));
    }

    /// The settlement of an exit runs once: a second occupant reads the
    /// first one's settlement.
    #[tokio::test]
    async fn an_exit_is_settled_once_for_every_occupant() {
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);
        let signal = ChildExit::Reaped(ReapedExit::KilledBySignal(9));
        let killed = lost(LossCause::ChildDied, signal);
        let exit = ChildExitReport::new(
            ExecutionMode::SharedAsync,
            3,
            trigger_of_loss(&killed),
            Vec::new(),
            Vec::new(),
            &killed,
        );
        assert!(exit.loss.as_str().starts_with(LOST_CHILD_REASON_PREFIX));
        let runs = std::sync::atomic::AtomicUsize::new(0);
        let settle = || async {
            runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            SettledChildExit {
                ends: HashMap::from([
                    (first, Settlement::NotHeld),
                    (second, Settlement::LeftToRecovery),
                ]),
                decisions: HashMap::new(),
                wake_up_ends: HashMap::new(),
            }
        };
        let one = exit.settle_once(settle).await.clone();
        let two = exit.settle_once(settle).await.clone();
        assert_eq!(one, two);
        assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 1);
        let share = ChildExitReport::share_of(&exit, second);
        assert_eq!(share, ChildExitReport::share_of(&exit, second));
        assert_eq!(share.task_run_id(), second);
    }
}
