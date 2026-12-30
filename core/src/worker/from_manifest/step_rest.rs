//! What the last run of each claim turn left in the routes of the worker
//! ([`StepRest`]). It tells the claim loop which turns the next step runs, if
//! that step comes at once, and until when the loop waits. No notice comes at a
//! due time: the notice of a retry, of a delayed send or of a sleeping run goes
//! out when its entry is written.
//!
//! A turn that no doorbell named, and that left nothing due, does not run. A
//! notice can be lost, so a step at least every [`CLAIM_POLL_INTERVAL`] runs
//! every turn. The interval counts from the last such step and not from the last
//! wake: the doorbells of a busy route do not delay it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use rand::RngExt;
use tokio::time::Instant;

use super::seat_places::WakeUpsWait;
use perennial_core_model::core::task::execution::ExecutionMode;
use perennial_core_model::core::worker_bounds::CLAIM_POLL_INTERVAL;
use perennial_core_store::broker::claims::{LeftInRoutes, NextDue};
use perennial_core_store::broker::doorbells::RungTurns;

/// One claim turn of a claim step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ClaimTurn {
    /// The wake-ups that the budget serves.
    WakeUpsOf(ExecutionMode),
    /// The attempts that the budget serves, into its free seats.
    AttemptsOf(ExecutionMode),
    /// The attempts of every served mode, ahead of the free seats.
    AttemptsAhead,
    /// The look at the isolated routes of a worker whose isolated child starts on
    /// demand ([`super::on_demand`]). It claims nothing, and the step itself
    /// knows when a look is due, so no doorbell chooses it.
    LookForIsolatedWork,
}

/// The claim turns that one claim step runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ChosenTurns(BTreeSet<ClaimTurn>);

impl ChosenTurns {
    /// Whether the step runs `turn`. Pure.
    pub(super) fn has(&self, turn: ClaimTurn) -> bool {
        self.0.contains(&turn)
    }
}

/// What the last run of each claim turn left in the routes of the worker. A
/// turn without an entry never ran.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StepRest {
    left: BTreeMap<ClaimTurn, LeftInRoutes>,
    /// When a step runs every turn, whatever the doorbells told.
    every_turn_at: Instant,
    /// The turns that claim again soon, because a free permit was in a locked row.
    repeats: BTreeMap<ClaimTurn, PermitRepeat>,
}

/// The next claim of a turn whose permit was free in a row that another session held locked.
/// That session is a claim, an end or a registration, so it lets go soon; it rings no doorbell
/// when it used no permit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PermitRepeat {
    /// How many claims in a row found the row locked.
    found_locked: u32,
    /// `None` after the last repeat: the step that runs every turn claims next.
    at: Option<Instant>,
}

/// The pause before the first repeat. Engine tuning: a shorter one asks more often while the row
/// is held, a longer one lets a due entry wait longer. No promise depends on it: each pause is
/// twice the one before, and the repeats end where the poll comes first.
const FIRST_PERMIT_REPEAT: Duration = Duration::from_millis(5);

impl PermitRepeat {
    /// The repeat after `found_locked` claims in a row found the row locked, the last one at
    /// `now`. `share` (0 to 1) spreads the workers that were refused together over the second half
    /// of the pause. No repeat comes when the pause reaches [`CLAIM_POLL_INTERVAL`]: the poll is
    /// the repair then. Pure.
    fn after(found_locked: u32, now: Instant, share: f64) -> Self {
        let doubled = 2_u32.saturating_pow(found_locked.saturating_sub(1));
        let pause = FIRST_PERMIT_REPEAT.saturating_mul(doubled);
        Self {
            found_locked,
            at: (pause < CLAIM_POLL_INTERVAL)
                .then(|| now + pause.mul_f64(0.5 + share.clamp(0.0, 1.0) / 2.0)),
        }
    }
}

/// Whether the later claim turns of one step can find a free permit of the cluster.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum ClusterPermits {
    /// No turn of the step saw the cluster without a free permit, or it has no limit.
    #[default]
    MayBeFree,
    /// A turn of the step saw it, or used the last permit. A permit that comes back after that
    /// has a notice of its own, which starts the next step.
    NoneFree,
}

impl ClusterPermits {
    /// What the step knows after a turn that left `left`. Pure.
    pub(super) const fn after(self, left: LeftInRoutes) -> Self {
        match left {
            LeftInRoutes::ClusterWithoutPermit(_) => Self::NoneFree,
            LeftInRoutes::MoreCanBeDue
            | LeftInRoutes::NoneDue(_)
            | LeftInRoutes::QueueWithoutPermit(_)
            | LeftInRoutes::FreePermitHeld(_)
            | LeftInRoutes::NotRead => self,
        }
    }
}

/// What the claim loop does after a claim step.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum AfterStep {
    /// Claim again at once: the step claimed, and more due entries can wait.
    ClaimAgain(StepRest),
    /// Wait for work, no longer than until the first later due time.
    WaitForWork(StepRest),
}

impl StepRest {
    /// The rest before the first step, at `now`: that step runs every turn.
    pub(super) const fn before_the_first_step(now: Instant) -> Self {
        Self {
            left: BTreeMap::new(),
            every_turn_at: now,
            repeats: BTreeMap::new(),
        }
    }

    /// The turns that a step at `now` runs for a worker of `budgets`: each turn
    /// that `rung` names, that left more due entries or read none, or whose
    /// later due time came. The turn ahead of the free seats runs also with any
    /// turn of attempts. When every turn is asked, or the time for it came, all
    /// run, and the next time is one interval later.
    pub(super) fn choose(
        &mut self,
        budgets: &[ExecutionMode],
        rung: &RungTurns,
        now: Instant,
    ) -> ChosenTurns {
        let every = rung.asks_every_turn() || self.every_turn_at <= now;
        if every {
            self.every_turn_at = now + CLAIM_POLL_INTERVAL;
        }
        let mut chosen = BTreeSet::new();
        for &budget in budgets {
            let wake_ups = ClaimTurn::WakeUpsOf(budget);
            if every || rung.wake_up_rang(budget) || self.can_find_work(wake_ups, now) {
                let _new: bool = chosen.insert(wake_ups);
            }
            let attempts = ClaimTurn::AttemptsOf(budget);
            if every || rung.attempt_rang(budget) || self.can_find_work(attempts, now) {
                let _new: bool = chosen.insert(attempts);
                let _with_it: bool = chosen.insert(ClaimTurn::AttemptsAhead);
            }
        }
        if self.can_find_work(ClaimTurn::AttemptsAhead, now) {
            let _new: bool = chosen.insert(ClaimTurn::AttemptsAhead);
        }
        ChosenTurns(chosen)
    }

    /// The rest of a step at `now` that ran no claim turn, because the claim
    /// gate was closed: every turn has still to read its routes, also for the
    /// doorbells that this step took. The next step runs every turn, so the time
    /// for that starts again: the loop waits and does not try at once.
    pub(super) fn of_closed_gate(mut self, now: Instant) -> Self {
        for left in self.left.values_mut() {
            *left = LeftInRoutes::NotRead;
        }
        self.repeats.clear();
        self.every_turn_at = now + CLAIM_POLL_INTERVAL;
        self
    }

    /// Notes what a run of `turn` left, in place of what its run before left.
    pub(super) fn note(&mut self, turn: ClaimTurn, left: LeftInRoutes) {
        let _before: Option<LeftInRoutes> = self.left.insert(turn, left);
        match left {
            LeftInRoutes::FreePermitHeld(_) => {
                let before = self
                    .repeats
                    .get(&turn)
                    .map_or(0, |repeat| repeat.found_locked);
                let share = rand::rng().random_range(0.0..=1.0);
                let next = PermitRepeat::after(before.saturating_add(1), Instant::now(), share);
                let _replaced = self.repeats.insert(turn, next);
            }
            LeftInRoutes::MoreCanBeDue
            | LeftInRoutes::NoneDue(_)
            | LeftInRoutes::QueueWithoutPermit(_)
            | LeftInRoutes::ClusterWithoutPermit(_)
            | LeftInRoutes::NotRead => {
                let _ended = self.repeats.remove(&turn);
            }
        }
    }

    /// Notes what a run of the turn ahead of the free seats left. When it saw the end of
    /// the due entries, the budgets `read` have none either: it read all their modes. So a
    /// budget whose own turn before it stopped at its room runs again only for a reason: a
    /// doorbell, the later due time, or the step that runs every turn. An earlier due time
    /// that the budget knew stays: it can have come between the two turns.
    ///
    /// A claim passes over an entry that another session holds locked. When that session
    /// rolls back, no doorbell rings for the entry, and the step that runs every turn finds
    /// it. This holds for the end that a turn of the budget saw itself, too.
    pub(super) fn note_ahead(&mut self, left: LeftInRoutes, read: &[ExecutionMode]) {
        match left {
            LeftInRoutes::NoneDue(next) => {
                for &budget in read {
                    let turn = ClaimTurn::AttemptsOf(budget);
                    let known = self.left.get(&turn).copied().and_then(later_due_time);
                    self.note(turn, LeftInRoutes::NoneDue(earlier_of(next, known)));
                }
            }
            LeftInRoutes::MoreCanBeDue
            | LeftInRoutes::QueueWithoutPermit(_)
            | LeftInRoutes::ClusterWithoutPermit(_)
            | LeftInRoutes::FreePermitHeld(_)
            | LeftInRoutes::NotRead => {}
        }
        self.note(ClaimTurn::AttemptsAhead, left);
    }

    /// Notes that `turn` sent no claim, because an earlier turn of the step saw that the cluster
    /// has no free permit. Its own claim would leave the same, so the next step runs it again.
    pub(super) fn note_full_cluster(&mut self, turn: ClaimTurn) {
        self.note(turn, LeftInRoutes::ClusterWithoutPermit(NextDue::NoneWaits));
    }

    /// Forgets what `turn` left, because it had no room to run: a later step
    /// runs it again, and an earlier due time of it ends no wait.
    pub(super) fn forget(&mut self, turn: ClaimTurn) {
        let _before: Option<LeftInRoutes> = self.left.remove(&turn);
        let _ended = self.repeats.remove(&turn);
    }

    /// What the claim loop does after the step, which took `claimed` entries
    /// from the due ones: begun, kept, parked or ended. A step that took none
    /// waits, also when more due entries can wait: each claim that it gave back
    /// comes back with a notice or at a later due time.
    pub(super) fn after_claiming(self, claimed: usize) -> AfterStep {
        let more_can_wait = self
            .left
            .values()
            .any(|left| matches!(left, LeftInRoutes::MoreCanBeDue));
        match (claimed, more_can_wait) {
            (1.., true) => AfterStep::ClaimAgain(self),
            (0, true) | (_, false) => AfterStep::WaitForWork(self),
        }
    }

    /// Whether due entries can wait for a seat: a turn saw no end of them, a turn
    /// left out a queue with no free permit, or a turn read none. The run that frees
    /// a seat gave its permit back before. Every entry that became due after the step rang, or its
    /// due time is known. Pure.
    pub(super) fn needs_a_seat(&self) -> bool {
        self.left.values().any(|left| match left {
            LeftInRoutes::MoreCanBeDue
            | LeftInRoutes::QueueWithoutPermit(_)
            | LeftInRoutes::ClusterWithoutPermit(_)
            | LeftInRoutes::FreePermitHeld(_)
            | LeftInRoutes::NotRead => true,
            LeftInRoutes::NoneDue(_) => false,
        })
    }

    /// Whether a turn left due entries that a free place alone can take. An entry that waits for
    /// a permit of the cluster is none: a place opens while the end that gives its permit back
    /// can still be in its write. The seat given back after that write, or the notice of the
    /// permit, starts the step that claims it. Pure.
    pub(super) fn needs_a_place_alone(&self) -> bool {
        self.left.values().any(|left| match left {
            LeftInRoutes::MoreCanBeDue
            | LeftInRoutes::QueueWithoutPermit(_)
            | LeftInRoutes::FreePermitHeld(_)
            | LeftInRoutes::NotRead => true,
            LeftInRoutes::ClusterWithoutPermit(_) | LeftInRoutes::NoneDue(_) => false,
        })
    }

    /// Whether a claim ahead of the free seats can find due entries once the buffer
    /// has room: it had none at its last turn, or that turn saw no end of them. At a cluster
    /// without a free permit it finds none, as at [`Self::needs_a_place_alone`]. Pure.
    pub(super) fn can_claim_ahead(&self) -> bool {
        match self.left.get(&ClaimTurn::AttemptsAhead) {
            None
            | Some(
                LeftInRoutes::MoreCanBeDue
                | LeftInRoutes::QueueWithoutPermit(_)
                | LeftInRoutes::FreePermitHeld(_)
                | LeftInRoutes::NotRead,
            ) => true,
            Some(LeftInRoutes::ClusterWithoutPermit(_) | LeftInRoutes::NoneDue(_)) => false,
        }
    }

    /// Whether a due wake-up of `budget` can wait for a seat: its last turn saw no
    /// end of them, or had no seat to claim for and read nothing. Pure.
    pub(super) fn wake_ups_wait(&self, budget: ExecutionMode) -> WakeUpsWait {
        match self.left.get(&ClaimTurn::WakeUpsOf(budget)) {
            Some(
                LeftInRoutes::MoreCanBeDue
                | LeftInRoutes::QueueWithoutPermit(_)
                | LeftInRoutes::ClusterWithoutPermit(_)
                | LeftInRoutes::FreePermitHeld(_)
                | LeftInRoutes::NotRead,
            ) => WakeUpsWait::MaybeDue,
            None | Some(LeftInRoutes::NoneDue(_)) => WakeUpsWait::NoneDue,
        }
    }

    /// The end of a wait for work: the first later due time of any turn, the next claim after a
    /// locked row of a free permit, or the
    /// time at which every turn runs, when that comes before. Pure.
    pub(super) fn wait_end(&self) -> Instant {
        self.left
            .values()
            .filter_map(|left| later_due_time(*left))
            .chain(self.repeats.values().filter_map(|repeat| repeat.at))
            .fold(self.every_turn_at, Instant::min)
    }

    /// Notes in `rung` each budget whose attempts or wake-ups have a due time that
    /// came by `now`: an entry of that budget waits to be claimed, as at a doorbell.
    pub(super) fn ring_those_due_by(&self, now: Instant, rung: &mut RungTurns) {
        for (&turn, &left) in &self.left {
            match (turn, later_due_time(left)) {
                (ClaimTurn::AttemptsOf(budget), Some(due_at)) if due_at <= now => {
                    rung.note_attempt_of(budget);
                }
                (ClaimTurn::WakeUpsOf(budget), Some(due_at)) if due_at <= now => {
                    rung.note_wake_up_of(budget);
                }
                (
                    ClaimTurn::AttemptsOf(_)
                    | ClaimTurn::WakeUpsOf(_)
                    | ClaimTurn::AttemptsAhead
                    | ClaimTurn::LookForIsolatedWork,
                    _,
                ) => {}
            }
        }
    }

    /// Whether a run of `turn` at `now` can find work that no doorbell tells:
    /// it never ran, its last run left more due entries, left out a queue with no
    /// free permit or read none, or its
    /// later due time came. Pure.
    fn can_find_work(&self, turn: ClaimTurn, now: Instant) -> bool {
        match self.left.get(&turn) {
            None
            | Some(
                LeftInRoutes::MoreCanBeDue
                | LeftInRoutes::QueueWithoutPermit(_)
                | LeftInRoutes::ClusterWithoutPermit(_)
                | LeftInRoutes::FreePermitHeld(_)
                | LeftInRoutes::NotRead,
            ) => true,
            Some(LeftInRoutes::NoneDue(NextDue::At(due_at))) => *due_at <= now,
            Some(LeftInRoutes::NoneDue(NextDue::NoneWaits)) => false,
        }
    }
}

/// The earlier one of `next` and of a due time that was known before it. Pure.
fn earlier_of(next: NextDue, known: Option<Instant>) -> NextDue {
    match (next, known) {
        (NextDue::At(at), Some(known)) => NextDue::At(at.min(known)),
        (NextDue::NoneWaits, Some(known)) => NextDue::At(known),
        (next, None) => next,
    }
}

/// The later due time that a turn left, if it knows one. Pure.
const fn later_due_time(left: LeftInRoutes) -> Option<Instant> {
    match left {
        LeftInRoutes::NoneDue(NextDue::At(due_at))
        | LeftInRoutes::QueueWithoutPermit(NextDue::At(due_at))
        | LeftInRoutes::ClusterWithoutPermit(NextDue::At(due_at))
        | LeftInRoutes::FreePermitHeld(NextDue::At(due_at)) => Some(due_at),
        LeftInRoutes::NoneDue(NextDue::NoneWaits)
        | LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits)
        | LeftInRoutes::ClusterWithoutPermit(NextDue::NoneWaits)
        | LeftInRoutes::FreePermitHeld(NextDue::NoneWaits)
        | LeftInRoutes::MoreCanBeDue
        | LeftInRoutes::NotRead => None,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    const ISOLATED: ExecutionMode = ExecutionMode::Isolated;
    const ASYNC: ExecutionMode = ExecutionMode::SharedAsync;
    const BUDGETS: [ExecutionMode; 2] = [ISOLATED, ASYNC];
    const NONE_WAITS: LeftInRoutes = LeftInRoutes::NoneDue(NextDue::NoneWaits);

    fn due_in(base: Instant, seconds: u64) -> LeftInRoutes {
        LeftInRoutes::NoneDue(NextDue::At(base + Duration::from_secs(seconds)))
    }

    /// The rest at `base` of a first step whose every turn left nothing.
    fn drained(base: Instant) -> StepRest {
        let mut rest = StepRest::before_the_first_step(base);
        let _every: ChosenTurns = rest.choose(&BUDGETS, &RungTurns::default(), base);
        for budget in BUDGETS {
            rest.note(ClaimTurn::WakeUpsOf(budget), NONE_WAITS);
            rest.note(ClaimTurn::AttemptsOf(budget), NONE_WAITS);
        }
        rest.note(ClaimTurn::AttemptsAhead, NONE_WAITS);
        rest
    }

    fn every_turn() -> ChosenTurns {
        ChosenTurns(BTreeSet::from([
            ClaimTurn::WakeUpsOf(ISOLATED),
            ClaimTurn::WakeUpsOf(ASYNC),
            ClaimTurn::AttemptsOf(ISOLATED),
            ClaimTurn::AttemptsOf(ASYNC),
            ClaimTurn::AttemptsAhead,
        ]))
    }

    fn turns<const N: usize>(turns: [ClaimTurn; N]) -> ChosenTurns {
        ChosenTurns(BTreeSet::from(turns))
    }

    #[test]
    fn the_first_step_and_a_step_that_is_asked_for_every_turn_run_every_turn() {
        let base = Instant::now();
        let mut first = StepRest::before_the_first_step(base);
        assert_eq!(
            first.choose(&BUDGETS, &RungTurns::default(), base),
            every_turn()
        );

        let mut asked = RungTurns::default();
        asked.note_every_turn();
        assert_eq!(drained(base).choose(&BUDGETS, &asked, base), every_turn());
    }

    /// The claim ahead read the same routes after the claim for the seats, so its empty
    /// queue is an empty queue for both. Any other answer of it says nothing about them.
    #[test]
    fn the_end_of_the_due_entries_that_the_claim_ahead_saw_holds_for_the_budgets_it_read() {
        let now = Instant::now();
        let after = |ahead: LeftInRoutes, read: &[ExecutionMode]| {
            let mut rest = drained(now);
            rest.note(ClaimTurn::AttemptsOf(ASYNC), LeftInRoutes::MoreCanBeDue);
            rest.note_ahead(ahead, read);
            rest
        };
        let seen = after(NONE_WAITS, &[ASYNC]);
        assert!(!seen.needs_a_seat());
        assert!(!seen.can_claim_ahead());
        let later = after(due_in(now, 1), &[ASYNC]);
        assert!(!later.can_find_work(ClaimTurn::AttemptsOf(ASYNC), now));
        let due = now + Duration::from_secs(1);
        assert!(later.can_find_work(ClaimTurn::AttemptsOf(ASYNC), due));
        assert!(after(NONE_WAITS, &[ISOLATED]).needs_a_seat());
        // a due time that passed between the two turns runs the turn at once
        for (ahead, known) in [(NONE_WAITS, 0), (due_in(now, 5), 0), (due_in(now, 0), 5)] {
            let mut rest = drained(now);
            rest.note(ClaimTurn::AttemptsOf(ASYNC), due_in(now, known));
            rest.note_ahead(ahead, &[ASYNC]);
            assert!(
                rest.can_find_work(ClaimTurn::AttemptsOf(ASYNC), now),
                "{ahead:?}"
            );
        }
        for ahead in [
            LeftInRoutes::MoreCanBeDue,
            LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits),
            LeftInRoutes::NotRead,
        ] {
            assert!(after(ahead, &[ASYNC]).needs_a_seat(), "{ahead:?}");
        }
    }

    /// The pauses double and end before the poll, which is the repair after them.
    #[test]
    fn the_repeats_after_a_locked_permit_row_pause_longer_each_time_and_end_at_the_poll() {
        let now = Instant::now();
        let pause = |found, share| {
            PermitRepeat::after(found, now, share)
                .at
                .map(|at| at.duration_since(now))
        };
        let millis = |count| Some(Duration::from_millis(count));
        assert_eq!((pause(1, 1.0), pause(2, 1.0)), (millis(5), millis(10)));
        assert_eq!(pause(2, 0.0), millis(5), "at least half of the pause");
        let all: Vec<Duration> = (1..=40).map_while(|found| pause(found, 1.0)).collect();
        assert_eq!(all.len(), 10);
        assert!(all.iter().all(|one| *one < CLAIM_POLL_INTERVAL));
        assert_eq!(pause(11, 0.0), None);
        assert_eq!(pause(u32::MAX, 0.0), None);
    }

    #[test]
    fn a_locked_permit_row_ends_the_wait_early_until_a_claim_finds_it_free() {
        let now = Instant::now();
        let turn = ClaimTurn::AttemptsOf(ASYNC);
        let mut rest = drained(now);
        rest.note(turn, LeftInRoutes::FreePermitHeld(NextDue::NoneWaits));
        assert!(rest.wait_end() < now + Duration::from_secs(1));
        let chosen = rest.choose(&BUDGETS, &RungTurns::default(), now);
        assert!(chosen.has(turn));
        rest.note(turn, LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits));
        assert_eq!(rest.wait_end(), rest.every_turn_at);
    }

    /// The turns after a full cluster send no claim, and the next step runs them again.
    #[test]
    fn a_turn_that_saw_the_cluster_full_ends_the_claims_of_its_step_alone() {
        let full = LeftInRoutes::ClusterWithoutPermit(NextDue::NoneWaits);
        let may_be_free = ClusterPermits::default();
        for left in [
            NONE_WAITS,
            LeftInRoutes::MoreCanBeDue,
            LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits),
            LeftInRoutes::FreePermitHeld(NextDue::NoneWaits),
            LeftInRoutes::NotRead,
        ] {
            assert_eq!(may_be_free.after(left), ClusterPermits::MayBeFree);
            assert_eq!(
                may_be_free.after(full).after(left),
                ClusterPermits::NoneFree
            );
        }
        let now = Instant::now();
        let mut rest = drained(now);
        rest.note_full_cluster(ClaimTurn::AttemptsOf(ASYNC));
        let chosen = rest.choose(&BUDGETS, &RungTurns::default(), now);
        assert!(chosen.has(ClaimTurn::AttemptsOf(ASYNC)));
        assert!(!chosen.has(ClaimTurn::AttemptsOf(ISOLATED)));
        assert_eq!(
            rest.wait_end(),
            rest.every_turn_at,
            "no due time ends the wait"
        );
    }

    /// A queue whose permits are all taken keeps its note: a claim runs again when the
    /// seat of the run that held the permit is free.
    #[test]
    fn a_claim_ahead_that_left_out_a_queue_with_no_permit_keeps_the_reason_to_claim() {
        let now = Instant::now();
        let without = LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits);
        let mut rest = drained(now);
        rest.note(ClaimTurn::AttemptsOf(ASYNC), without);
        rest.note_ahead(without, &[ASYNC]);
        assert!(rest.needs_a_seat());
        let chosen = rest.choose(&BUDGETS, &RungTurns::default(), now);
        assert!(chosen.has(ClaimTurn::AttemptsOf(ASYNC)));
    }

    #[test]
    fn a_step_runs_only_the_turns_that_rang_or_that_left_work() {
        let base = Instant::now();
        let quiet = RungTurns::default();
        assert_eq!(drained(base).choose(&BUDGETS, &quiet, base), turns([]));

        let mut rung = RungTurns::default();
        rung.note_attempt_of(ASYNC);
        assert_eq!(
            drained(base).choose(&BUDGETS, &rung, base),
            turns([ClaimTurn::AttemptsOf(ASYNC), ClaimTurn::AttemptsAhead]),
        );
        for left in [
            LeftInRoutes::MoreCanBeDue,
            LeftInRoutes::NotRead,
            due_in(base, 0),
        ] {
            let mut rest = drained(base);
            rest.note(ClaimTurn::WakeUpsOf(ISOLATED), left);
            assert_eq!(
                rest.choose(&BUDGETS, &quiet, base),
                turns([ClaimTurn::WakeUpsOf(ISOLATED)]),
                "{left:?}"
            );
        }
    }

    /// The doorbells of a busy route wake the loop all the time. A lost notice of
    /// another route is found by the step that runs every turn.
    #[test]
    fn rings_of_one_route_do_not_delay_the_step_that_runs_every_turn() {
        let base = Instant::now();
        let mut rest = drained(base);
        let mut rung = RungTurns::default();
        rung.note_attempt_of(ISOLATED);
        let busy = turns([ClaimTurn::AttemptsOf(ISOLATED), ClaimTurn::AttemptsAhead]);
        for seconds in 1..CLAIM_POLL_INTERVAL.as_secs() {
            let now = base + Duration::from_secs(seconds);
            assert_eq!(rest.choose(&BUDGETS, &rung, now), busy);
            assert_eq!(rest.wait_end(), base + CLAIM_POLL_INTERVAL);
        }
        let end = base + CLAIM_POLL_INTERVAL;
        assert_eq!(rest.choose(&BUDGETS, &rung, end), every_turn());
        assert_eq!(
            rest.choose(&BUDGETS, &rung, end),
            busy,
            "once in an interval"
        );
    }

    #[test]
    fn a_closed_gate_keeps_each_turn_for_the_next_step() {
        let base = Instant::now();
        let late = base + CLAIM_POLL_INTERVAL * 2;
        let mut rest = drained(base).of_closed_gate(late);
        assert!(rest.needs_a_seat());
        assert_eq!(rest.wait_end(), late + CLAIM_POLL_INTERVAL, "no spin");
        assert_eq!(
            rest.choose(&BUDGETS, &RungTurns::default(), base),
            every_turn()
        );
    }

    #[test]
    fn the_wait_ends_at_the_first_later_due_time_and_at_the_latest_at_the_next_full_step() {
        let base = Instant::now();
        let mut rest = drained(base);
        assert_eq!(rest.wait_end(), base + CLAIM_POLL_INTERVAL);
        rest.note(ClaimTurn::AttemptsOf(ASYNC), due_in(base, 60));
        assert_eq!(rest.wait_end(), base + CLAIM_POLL_INTERVAL);
        rest.note(ClaimTurn::WakeUpsOf(ISOLATED), due_in(base, 3));
        rest.note(ClaimTurn::AttemptsOf(ISOLATED), due_in(base, 1));
        assert_eq!(rest.wait_end(), base + Duration::from_secs(1));
    }

    #[test]
    fn a_turn_without_room_ends_no_wait_and_runs_in_a_later_step() {
        let base = Instant::now();
        let mut rest = drained(base);
        rest.note(ClaimTurn::AttemptsAhead, due_in(base, 0));
        rest.forget(ClaimTurn::AttemptsAhead);
        assert_eq!(rest.wait_end(), base + CLAIM_POLL_INTERVAL);
        assert!(!rest.needs_a_seat());
        assert_eq!(
            rest.choose(&BUDGETS, &RungTurns::default(), base),
            turns([ClaimTurn::AttemptsAhead])
        );
    }

    #[test]
    fn a_due_time_that_came_rings_for_its_kind_and_its_budget_alone() {
        let base = Instant::now();
        let mut rest = drained(base);
        rest.note(ClaimTurn::WakeUpsOf(ASYNC), due_in(base, 1));
        rest.note(ClaimTurn::AttemptsOf(ISOLATED), due_in(base, 1));
        rest.note(ClaimTurn::AttemptsOf(ASYNC), due_in(base, 2));

        let mut rung = RungTurns::default();
        rest.ring_those_due_by(base + Duration::from_secs(1), &mut rung);

        assert!(rung.attempt_rang(ISOLATED));
        assert!(!rung.attempt_rang(ASYNC));
        assert!(rung.wake_up_rang(ASYNC));
        assert!(!rung.wake_up_rang(ISOLATED));
    }

    /// The next look at the isolated routes of a worker with shared children only
    /// ends the wait in time. It is no claim turn: it chooses none and rings for none.
    #[test]
    fn a_look_for_isolated_work_ends_the_wait_and_chooses_no_claim_turn() {
        let base = Instant::now();
        let mut rest = drained(base);
        rest.note(ClaimTurn::LookForIsolatedWork, due_in(base, 2));
        assert_eq!(rest.wait_end(), base + Duration::from_secs(2));

        let look_time = base + Duration::from_secs(2);
        let mut rung = RungTurns::default();
        rest.ring_those_due_by(look_time, &mut rung);
        assert_eq!(rest.choose(&BUDGETS, &rung, look_time), turns([]));

        rest.note(ClaimTurn::LookForIsolatedWork, LeftInRoutes::NotRead);
        assert!(rest.needs_a_seat(), "work waits for the place of a seat");
    }

    #[test]
    fn a_freed_seat_has_work_only_when_a_turn_did_not_see_the_end_of_the_due_entries() {
        let base = Instant::now();
        let needs_a_seat = |left: LeftInRoutes| {
            let mut rest = drained(base);
            rest.note(ClaimTurn::AttemptsOf(ISOLATED), left);
            rest.needs_a_seat()
        };
        assert!(!needs_a_seat(NONE_WAITS));
        assert!(!needs_a_seat(due_in(base, 1)));
        assert!(needs_a_seat(LeftInRoutes::MoreCanBeDue));
        assert!(needs_a_seat(LeftInRoutes::NotRead));
    }

    /// An entry that waits for a permit of the cluster is claimed when the seat of the run that
    /// held the permit is given back, and not when a place opens.
    #[test]
    fn a_place_alone_helps_no_entry_that_waits_for_a_permit_of_the_cluster() {
        let after = |turn: ClaimTurn, left: LeftInRoutes| {
            let mut rest = drained(Instant::now());
            rest.note(turn, left);
            rest
        };
        let full = LeftInRoutes::ClusterWithoutPermit(NextDue::NoneWaits);
        let own = after(ClaimTurn::AttemptsOf(ASYNC), full);
        assert!(own.needs_a_seat());
        assert!(!own.needs_a_place_alone());
        assert!(!after(ClaimTurn::AttemptsAhead, full).can_claim_ahead());
        for left in [
            LeftInRoutes::MoreCanBeDue,
            LeftInRoutes::QueueWithoutPermit(NextDue::NoneWaits),
            LeftInRoutes::FreePermitHeld(NextDue::NoneWaits),
            LeftInRoutes::NotRead,
        ] {
            let own = after(ClaimTurn::AttemptsOf(ASYNC), left);
            assert!(own.needs_a_place_alone(), "{left:?}");
            assert!(
                after(ClaimTurn::AttemptsAhead, left).can_claim_ahead(),
                "{left:?}"
            );
        }
    }

    #[test]
    fn a_step_is_followed_at_once_only_when_it_claimed_and_a_turn_saw_no_end_of_the_due_entries() {
        let base = Instant::now();
        let mut full = drained(base);
        full.note(ClaimTurn::AttemptsOf(ISOLATED), LeftInRoutes::MoreCanBeDue);
        assert_eq!(
            full.clone().after_claiming(3),
            AfterStep::ClaimAgain(full.clone())
        );
        assert_eq!(
            full.clone().after_claiming(0),
            AfterStep::WaitForWork(full),
            "every claim of the turn was dropped"
        );
        let mut unread = drained(base);
        unread.note(ClaimTurn::AttemptsOf(ISOLATED), LeftInRoutes::NotRead);
        assert_eq!(
            unread.clone().after_claiming(3),
            AfterStep::WaitForWork(unread),
            "no due entry was left"
        );
    }

    /// A queue with no free permit was left out: the next step reads it again, a freed
    /// seat ends the wait for it, and a later due time of the other queues still does.
    #[test]
    fn a_turn_that_left_out_a_queue_without_a_permit_runs_again_and_keeps_its_due_time() {
        let base = Instant::now();
        let due_at = base + Duration::from_secs(1);
        let mut rest = drained(base);
        rest.note(
            ClaimTurn::AttemptsOf(ASYNC),
            LeftInRoutes::QueueWithoutPermit(NextDue::At(due_at)),
        );

        assert!(rest.needs_a_seat());
        assert_eq!(rest.wait_end(), due_at);
        let chosen = rest.choose(&BUDGETS, &RungTurns::default(), base);
        assert!(chosen.has(ClaimTurn::AttemptsOf(ASYNC)));
        assert!(!chosen.has(ClaimTurn::AttemptsOf(ISOLATED)));
    }
}
