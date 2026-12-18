//! The drain of a shared slot: the child of the slot that drains beside the
//! child that the slot serves, in its own task.
//!
//! A shared child that closes while it holds an occupant with time left
//! drains here, for every close reason but the stop of the pools: it takes
//! no new occupant, its occupants go on to their own ends, it retires after
//! its last occupant, and the worker kills it when only stuck occupants
//! remain in it, or at the `max_drain_time` of its pool after its first
//! stuck occupant. While it drains, its slot boots a replacement child that
//! serves new occupants, so the wake-ups that its occupants wait for (a
//! stop, a deadline of their runs) find a seat. A slot holds at most two
//! generations:
//! - the generation that the slot task serves;
//! - at most one [`DrainingGeneration`], in the task of [`SlotDrain`].
//!
//! A generation that closes while the drain of its slot is taken drains in
//! the slot task, and moves to the drain once the earlier draining child
//! ended: the slot never runs a third generation.
//!
//! The draining generation writes only its own entries: the draining child
//! of its slot on the board and the draining load in placement. Its end
//! takes the one end path of a shared child with its own facts (its kill,
//! its occupants, its finished occupants), and counts its defect against
//! the slot.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

use super::super::defects::{
    AfterDefect, CatchPanic, GenerationEnd, SharedSlotDefects, SlotDefect,
};
use super::super::replacement::{tell_replaced, ChildLeave, GenerationChild};
use super::super::shared::{SharedPoolShared, SlotRole};
use super::{
    end_generation, note_finished, serve_step, ChildService, DrainSeat, Flow,
    Generation, GenerationExit, GenerationRole, KillSent,
};
use crate::telemetry::labels::ReplaceReason;
use crate::worker::executor::protocol::ProcessId;

/// A generation whose child drains: it is closed to new occupants, no kill
/// was sent, and it holds an occupant; its drain clock runs from its first
/// stuck occupant. Only [`DrainingGeneration::of`] builds one; the task that
/// serves it never takes an occupant ([`GenerationRole::Draining`]), and a
/// closed child never opens again, so a slot never holds two children that
/// take occupants.
pub(super) struct DrainingGeneration(Generation);

impl DrainingGeneration {
    /// The generation that the slot task hands off to its drain.
    ///
    /// # Panics
    ///
    /// When `generation` is open, was killed or holds no occupant: the slot
    /// task hands off only a closed generation with occupants
    /// ([`super::hand_off_or_continue`]), so another one is a defect.
    pub(super) fn of(generation: Generation) -> Self {
        let closed = matches!(generation.service, ChildService::Closing(_));
        let not_killed = generation.kill == KillSent::NotSent;
        assert!(
            closed && not_killed && generation.occupant_count() > 0,
            "the slot handed off the child {} that does not drain: closed {closed}, not killed \
             {not_killed}, occupants {}",
            generation.channel.pid().get(),
            generation.occupant_count(),
        );
        Self(generation)
    }

    fn pid(&self) -> ProcessId {
        self.0.channel.pid()
    }
}

/// The task of the draining child of a slot. Dropping it aborts the task:
/// the abort of the slot task at the end of the pool stop reaches it.
pub(super) struct DrainTask {
    pid: ProcessId,
    /// Cancelled by the task as its last step.
    ended: CancellationToken,
    task: AbortOnDropHandle<()>,
}

/// The drain of a slot: free, or the one child that drains beside the
/// child that the slot task serves.
pub(super) enum SlotDrain {
    Free,
    Draining(DrainTask),
}

impl SlotDrain {
    /// Whether the drain is free, for the role of the serving generation.
    pub(super) fn seat(&self) -> DrainSeat {
        match self {
            Self::Free => DrainSeat::Free,
            Self::Draining(task) => DrainSeat::Taken {
                ended: task.ended.clone(),
            },
        }
    }

    /// Free the drain once the task of its child ended: join the task, so a
    /// panic outside its own catch is raised in the slot task.
    pub(super) async fn settle(&mut self) {
        match self {
            Self::Draining(task) if task.ended.is_cancelled() => {
                join(task).await;
                *self = Self::Free;
            }
            Self::Draining(_) | Self::Free => {}
        }
    }

    /// Move `draining` to the drain of slot `local` and start its task: its
    /// occupants move to the draining load in placement and its child to
    /// the draining child on the board, each under one lock, and the slot
    /// boots its replacement next.
    ///
    /// # Panics
    ///
    /// When the drain is taken: the slot hands off a generation only while
    /// its drain is free ([`super::hand_off_or_continue`]).
    pub(super) fn start(
        &mut self,
        pool: &Arc<SharedPoolShared>,
        local: usize,
        draining: DrainingGeneration,
        defects: &SharedSlotDefects,
    ) {
        let pid = draining.pid();
        if let Self::Draining(earlier) = self {
            panic!(
                "slot {local} handed off its child {} while its child {} drained",
                pid.get(),
                earlier.pid.get()
            );
        }
        let index = pool.first + local;
        let occupants = draining.0.occupants();
        let runs = u32::try_from(draining.0.occupant_count()).unwrap_or(u32::MAX);
        pool.hand_off_to_drain(local, occupants);
        pool.board.hand_off_to_drain(index, pid, runs);
        tracing::warn!(
            slot = index,
            pid = pid.get(),
            occupants = runs,
            service = ?draining.0.service,
            "a closed shared child goes on with its occupants in its own task; its slot boots a \
             replacement child that serves new tasks and wake-ups",
        );
        let ended = CancellationToken::new();
        let task = tokio::spawn(run_drain(
            Arc::clone(pool),
            local,
            draining,
            defects.clone(),
            ended.clone(),
        ));
        *self = Self::Draining(DrainTask {
            pid,
            ended,
            task: AbortOnDropHandle::new(task),
        });
    }

    /// Wait for the end of the draining child, if one drains: the stop of
    /// the pools bounds it (the drain deadline kills the child), and the
    /// abort of the slot task at the end of the stop aborts its task.
    pub(super) async fn finish(self) {
        match self {
            Self::Free => {}
            Self::Draining(mut task) => join(&mut task).await,
        }
    }
}

/// Wait for the task of a draining child. A panic of the task is raised;
/// a task that the runtime cancelled ended with nothing to raise.
async fn join(task: &mut DrainTask) {
    match (&mut task.task).await {
        Ok(()) => {}
        Err(error) => match error.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(_cancelled) => {}
        },
    }
}

/// The task of the draining child of slot `local`: serve it until its end,
/// count a defect of it, tell its replacement, clear its entries, and
/// cancel `ended` last.
async fn run_drain(
    pool: Arc<SharedPoolShared>,
    local: usize,
    draining: DrainingGeneration,
    defects: SharedSlotDefects,
    ended: CancellationToken,
) {
    let index = pool.first + local;
    let pid = draining.pid();
    let served = CatchPanic::new(serve_drain(&pool, local, draining, &defects)).await;
    let end = match served {
        Ok(end) => end,
        // The child was dropped with the generation; its channel kills it
        // on drop.
        Err(payload) => GenerationEnd::Defect(SlotDefect::panicked(payload.as_ref())),
    };
    pool.clear_draining_load(local);
    pool.board.end_drain(index, pid);
    let leave = match end {
        GenerationEnd::Ended(leave) => leave,
        GenerationEnd::Defect(defect) => {
            // The slot booted its replacement when this child began to
            // drain, so a defect boots nothing; a count at the limit has
            // failed the pools.
            let _after: AfterDefect = defects.count(&pool.board, index, defect);
            ChildLeave::For(ReplaceReason::SlotDefect)
        }
    };
    match pool.board.not_serving() {
        true => {}
        false => tell_replaced(&pool.board, index, GenerationChild::Booted(pid), leave),
    }
    ended.cancel();
}

/// Serve the draining generation of slot `local` until it ends, then end it
/// by the one end path of a shared child, in its draining role. A panic
/// while it serves is a defect: the child is killed, and every occupant of
/// it ends as at a loss.
async fn serve_drain(
    pool: &Arc<SharedPoolShared>,
    local: usize,
    draining: DrainingGeneration,
    defects: &SharedSlotDefects,
) -> GenerationEnd {
    let DrainingGeneration(mut generation) = draining;
    let mut finished_seen = generation.tasks_done;
    let exit = loop {
        let step = CatchPanic::new(serve_step(
            pool,
            local,
            &GenerationRole::Draining,
            &mut generation,
        ))
        .await;
        note_finished(&generation, &mut finished_seen, defects);
        match step {
            Ok(Flow::Continue) => {}
            Ok(Flow::End(exit)) => break exit,
            Ok(Flow::HandOff) => {
                unreachable!("a draining generation never moves to the drain: its role is draining")
            }
            Err(payload) => {
                let defect = SlotDefect::panicked(payload.as_ref());
                break GenerationExit::Lost(super::kill_at_defect(&mut generation, defect).await);
            }
        }
    };
    end_generation(pool, local, SlotRole::Draining, generation, exit).await
}
