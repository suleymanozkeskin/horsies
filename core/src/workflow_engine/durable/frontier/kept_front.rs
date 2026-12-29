//! The ended front of the active segment, which one wake-up keeps from turn to
//! turn ([`KeptFront`]).
//!
//! A wake-up that lingered runs the engine again, and each turn replays the
//! record of the segment. The steps before the first open one do not change any
//! more: no statement writes the row of an ended step. So a later turn of the same
//! wake-up reads only what comes after them.
//!
//! The front holds only rows that a turn read from the database, and that were
//! ended before that turn changed anything. Nothing that the engine wrote and did
//! not read back is in it. It goes with the wake-up; the next wake-up of the run
//! reads the whole segment.
//!
//! The decoded input of the segment stays beside the front ([`KeptInput`]): no
//! statement changes the input of a segment, so a later turn neither reads nor
//! decodes it. The bound of this memory: one decoded input for each open wake-up,
//! at most the stored value limit of the cluster, for at most the linger window.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::workflow_engine::durable::replay::{
    RecordedStepOutcomeRow, RecordedStepRow, SharedBytes,
};

/// The ended front that the turns of one wake-up share. A new one is empty.
#[derive(Debug, Clone, Default)]
pub(crate) struct KeptFront {
    front: Arc<Mutex<EndedFront>>,
    /// The input of the segment that the last turn ran; none before the first body.
    input: Arc<Mutex<Option<KeptInput>>>,
}

/// The input of one segment, as its body gets it.
#[derive(Debug, Clone)]
pub(crate) struct KeptInput {
    pub(super) segment: i32,
    pub(super) plain: SharedBytes,
}

/// The steps of one segment up to `through`, all ended, with their outcomes.
#[derive(Debug, Default)]
struct EndedFront {
    /// The last step before the segment: the front of another segment is of no use.
    segment_first_seq: i32,
    /// The last step of the front; [`Self::segment_first_seq`] when it is empty.
    through: i32,
    steps: Vec<RecordedStepRow>,
    outcomes: Vec<RecordedStepOutcomeRow>,
}

impl EndedFront {
    /// Whether it holds steps of the segment after `segment_first_seq`. Pure.
    const fn is_of(&self, segment_first_seq: i32) -> bool {
        self.segment_first_seq == segment_first_seq && self.through > segment_first_seq
    }
}

/// The last step before the first open one in `steps`, which are the steps after
/// `segment_first_seq` in their order; `segment_first_seq` when the first is open.
/// Pure.
pub(super) fn ended_through(segment_first_seq: i32, steps: &[RecordedStepRow]) -> i32 {
    steps
        .iter()
        .take_while(|step| step.state.is_ended())
        .last()
        .map_or(segment_first_seq, |step| step.step_seq)
}

impl KeptFront {
    /// The last step that a turn need not read again in the segment after
    /// `segment_first_seq`: a read of the later steps completes the front.
    pub(super) fn through(&self, segment_first_seq: i32) -> i32 {
        let front = self.lock();
        match front.is_of(segment_first_seq) {
            true => front.through,
            false => segment_first_seq,
        }
    }

    /// The kept steps of the segment after `segment_first_seq`, followed by `later`,
    /// the steps read after [`Self::through`].
    pub(super) fn steps_with(
        &self,
        segment_first_seq: i32,
        later: Vec<RecordedStepRow>,
    ) -> Vec<RecordedStepRow> {
        let front = self.lock();
        match front.is_of(segment_first_seq) {
            true => front.steps.iter().cloned().chain(later).collect(),
            false => later,
        }
    }

    /// The kept outcomes of the segment after `segment_first_seq`, followed by
    /// `later`, the outcomes read after [`Self::through`].
    pub(super) fn outcomes_with(
        &self,
        segment_first_seq: i32,
        later: Vec<RecordedStepOutcomeRow>,
    ) -> Vec<RecordedStepOutcomeRow> {
        let front = self.lock();
        match front.is_of(segment_first_seq) {
            true => front.outcomes.iter().cloned().chain(later).collect(),
            false => later,
        }
    }

    /// Keeps the steps and the outcomes up to `through` for the next turn. The
    /// caller read them in the segment after `segment_first_seq`, and `through` is
    /// the [`ended_through`] of the steps as the read gave them.
    pub(super) fn keep(
        &self,
        segment_first_seq: i32,
        through: i32,
        steps: &[RecordedStepRow],
        outcomes: &[RecordedStepOutcomeRow],
    ) {
        let mut front = self.lock();
        if !front.is_of(segment_first_seq) {
            *front = EndedFront {
                segment_first_seq,
                through: segment_first_seq,
                ..EndedFront::default()
            };
        }
        let is_new = |step_seq: i32| step_seq > front.through && step_seq <= through;
        let new_steps: Vec<_> = steps
            .iter()
            .filter(|step| is_new(step.step_seq))
            .cloned()
            .collect();
        let new_outcomes: Vec<_> = outcomes
            .iter()
            .filter(|outcome| is_new(outcome.step_seq))
            .cloned()
            .collect();
        front.steps.extend(new_steps);
        front.outcomes.extend(new_outcomes);
        front.through = front.through.max(through);
    }

    /// The input that a turn kept. Shares its bytes.
    pub(super) fn input(&self) -> Option<KeptInput> {
        self.input
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Keeps `input` for the next turn.
    pub(super) fn keep_input(&self, input: KeptInput) {
        *self.input.lock().unwrap_or_else(PoisonError::into_inner) = Some(input);
    }

    fn lock(&self) -> MutexGuard<'_, EndedFront> {
        self.front.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workflow_engine::durable::{DurableStepKind, DurableStepState};

    fn step(step_seq: i32, state: DurableStepState) -> RecordedStepRow {
        RecordedStepRow {
            step_seq,
            kind: DurableStepKind::QueuedTask,
            state,
            segment: 1,
            task_run_id: None,
            child_workflow_run_id: None,
            input_digest: None,
            due_at: None,
            started_at: None,
            ended_at: None,
            ended_rank: None,
            wait_member_step_seqs: None,
            remaining_members: None,
            inline_attempt_claimed_at: None,
            inline_attempt_began_at: None,
            inline_attempt_claim_generation: None,
            metadata: None,
        }
    }

    fn outcome(step_seq: i32) -> RecordedStepOutcomeRow {
        RecordedStepOutcomeRow {
            step_seq,
            outcome_kind: 1,
            error_code_id: None,
            error_code: None,
            envelope: Some(step_seq.to_be_bytes().to_vec().into()),
            signal: None,
        }
    }

    const ENDED: DurableStepState = DurableStepState::Succeeded;
    const OPEN: DurableStepState = DurableStepState::Started;

    #[test]
    fn the_front_ends_before_the_first_open_step() {
        let steps = [
            step(5, ENDED),
            step(6, ENDED),
            step(7, OPEN),
            step(8, ENDED),
        ];
        assert_eq!(ended_through(4, &steps), 6);
        assert_eq!(ended_through(6, &steps[2..]), 6);
        assert_eq!(ended_through(4, &steps[..2]), 6);
        assert_eq!(ended_through(4, &[]), 4);
    }

    #[test]
    fn each_turn_adds_the_steps_that_ended_and_gives_the_whole_segment() {
        let kept = KeptFront::default();
        assert_eq!(kept.through(4), 4);
        kept.keep(4, 5, &[step(5, ENDED), step(6, OPEN)], &[outcome(5)]);
        assert_eq!(kept.through(4), 5);

        let steps = kept.steps_with(4, vec![step(6, ENDED), step(7, OPEN)]);
        assert_eq!(steps, [step(5, ENDED), step(6, ENDED), step(7, OPEN)]);
        let outcomes = kept.outcomes_with(4, vec![outcome(6)]);
        assert_eq!(outcomes, [outcome(5), outcome(6)]);
        kept.keep(4, 6, &steps, &outcomes);

        assert_eq!(kept.through(4), 6);
        assert_eq!(kept.steps_with(4, Vec::new()), steps[..2]);
        assert_eq!(kept.outcomes_with(4, Vec::new()), outcomes);
    }

    #[test]
    fn the_front_of_another_segment_is_not_used() {
        let kept = KeptFront::default();
        kept.keep(4, 5, &[step(5, ENDED)], &[outcome(5)]);
        assert_eq!(kept.through(5), 5);
        assert_eq!(kept.steps_with(5, vec![step(6, OPEN)]), [step(6, OPEN)]);
        assert!(kept.outcomes_with(5, Vec::new()).is_empty());
        kept.keep(5, 6, &[step(6, ENDED)], &[outcome(6)]);
        assert_eq!(kept.steps_with(5, Vec::new()), [step(6, ENDED)]);
    }

    #[test]
    fn linger_turns_share_outcome_envelopes_and_signals_without_copying() {
        use chrono::{DateTime, Utc};

        use crate::workflow_engine::durable::replay::{OutcomeSignal, StoredSignal};

        let kept = KeptFront::default();
        let mut steps = Vec::with_capacity(51);
        let mut outcomes = Vec::with_capacity(51);
        let mut expected_ptrs = Vec::with_capacity(50);
        for seq in 1..=50_i32 {
            steps.push(step(seq, ENDED));
            let payload = vec![u8::try_from(seq).expect("seq fits u8"); 64 * 1024];
            let shared = crate::workflow_engine::durable::replay::SharedBytes::new(payload);
            expected_ptrs.push(shared.as_ptr());
            outcomes.push(RecordedStepOutcomeRow {
                step_seq: seq,
                outcome_kind: 1,
                error_code_id: None,
                error_code: None,
                envelope: Some(shared),
                signal: None,
            });
        }
        let signal = Arc::new(StoredSignal {
            signal_seq: 99,
            name: "paid".to_owned(),
            payload: vec![b's'; 64 * 1024],
            match_key_text: None,
            match_key_digest: None,
            arrived_at: DateTime::<Utc>::UNIX_EPOCH,
            dedup_digest: uuid::Uuid::nil(),
        });
        let expected_signal_ptr = signal.payload.as_ptr();
        steps.push(step(51, ENDED));
        outcomes.push(RecordedStepOutcomeRow {
            step_seq: 51,
            outcome_kind: 1,
            error_code_id: None,
            error_code: None,
            envelope: None,
            signal: Some(OutcomeSignal::Read(signal)),
        });

        kept.keep(0, 51, &steps, &outcomes);
        for _linger_turn in 0..5 {
            let replayed = kept.outcomes_with(0, Vec::new());
            assert_eq!(replayed.len(), 51);
            for (index, expected_ptr) in expected_ptrs.iter().enumerate() {
                let env = replayed[index].envelope.as_ref().expect("outcome envelope");
                assert_eq!(env.as_ptr(), *expected_ptr);
            }
            let Some(OutcomeSignal::Read(ref replayed_signal)) = replayed[50].signal else {
                panic!("expected OutcomeSignal::Read");
            };
            assert_eq!(replayed_signal.payload.as_ptr(), expected_signal_ptr);
        }
    }
}
