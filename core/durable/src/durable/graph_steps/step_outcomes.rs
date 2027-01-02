//! The stored outcomes of the steps of one graph run, as a slice needs them.
//!
//! An outcome can hold as many bytes as one stored value may have, so a slice reads
//! only the outcomes that it uses: those of the steps that a starting node binds,
//! that of the output node, and that of the failed step that the reason of a failed
//! run names. A slice reads each outcome once.
//!
//! For each step whose start the slice refused, it also holds the input that the end
//! hooks of the step get: no row holds that input.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::root_dispatch::RootStartContext;
use super::{load_step_values_in, LoadedStepValue};
use crate::durable::value_batches::{
    first_part_of_values, PlainBytes, ValueSize, STATEMENT_VALUES_BYTES_MAXIMUM,
};
use perennial_core_db::db::Transaction;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::step_value_home::{HeldStepError, HeldStepValue, SharedBytes};
use perennial_core_store::workflow_engine::hooks::refused_step::{RefusedStart, RefusedStepInput};
use perennial_core_store::workflow_engine::leaf_answer::LeafAnswer;

/// The outcome of a step that the slice read or recorded.
#[derive(Debug, Clone)]
enum HeldOutcome {
    /// No row holds a value of the step.
    NoValue,
    /// The slice made this outcome, and its rows are not written yet: this is the only copy.
    Recorded(HeldStepValue),
    /// A copy of a value in the rows. The slice lets it go when it reads others.
    Read(HeldStepValue, ValueSize),
    /// The rows hold a value of this size, which is not in memory.
    NotHeld(ValueSize),
}

/// The outcomes that one slice read and recorded.
#[derive(Debug, Default)]
pub struct StepOutcomes {
    held: HashMap<i32, HeldOutcome>,
    /// The stored bytes of the [`HeldOutcome::Read`] values.
    read_bytes: usize,
    /// The inputs of the steps with an end hook whose start this slice refused.
    refused_inputs: BTreeMap<i32, RefusedStepInput>,
    /// The packed errors of the steps whose start this slice refused, as an end hook
    /// of the step gets them.
    refusal_errors: BTreeMap<i32, SharedBytes>,
}

impl StepOutcomes {
    /// The outcomes of a slice that read the one of step `step_seq` and found no
    /// value.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn that_found_no_value_of(step_seq: i32) -> Self {
        Self {
            held: HashMap::from([(step_seq, HeldOutcome::NoValue)]),
            read_bytes: 0,
            refused_inputs: BTreeMap::new(),
            refusal_errors: BTreeMap::new(),
        }
    }

    /// Holds the outcome of the step `step_seq`, which this slice recorded.
    pub fn insert(&mut self, step_seq: i32, outcome: HeldStepValue) {
        let before = self.held.insert(step_seq, HeldOutcome::Recorded(outcome));
        if let Some(HeldOutcome::Read(_, size)) = before {
            self.read_bytes = self.read_bytes.saturating_sub(size.stored_bytes);
        }
    }

    /// Holds the error of the step `step_seq`, whose start this slice refused:
    /// `packed_error` is the stored form of `error`.
    pub(super) fn insert_refusal(
        &mut self,
        step_seq: i32,
        error: HeldStepError,
        packed_error: SharedBytes,
    ) {
        self.insert(step_seq, HeldStepValue::Failed(error));
        let _none_before = self.refusal_errors.insert(step_seq, packed_error);
    }

    /// Holds the input of the step `step_seq`, whose start this slice refuses, for
    /// the end hooks of the step.
    pub(super) fn hold_refused_input(&mut self, step_seq: i32, input: RefusedStepInput) {
        let _none_before = self.refused_inputs.insert(step_seq, input);
    }

    /// The refused starts of this slice whose steps have an end hook, by step. Pure.
    ///
    /// Panics: a refused start whose error this slice did not record
    /// ([`Self::insert_refusal`]).
    pub(super) fn refused_starts(&self) -> BTreeMap<i32, RefusedStart<'_>> {
        self.refused_inputs
            .iter()
            .map(|(step_seq, input)| {
                let error = self.refusal_errors.get(step_seq).unwrap_or_else(|| {
                    panic!("graph engine: refused step {step_seq} has no error")
                });
                let start = RefusedStart {
                    input: input.as_slice(),
                    error,
                };
                (*step_seq, start)
            })
            .collect()
    }

    /// The outcome of step `step_seq`; `None` when the step has none.
    ///
    /// Panics: the slice does not hold the outcome ([`Self::holds`]): it did not read it, or
    /// let it go, and did not record it. An outcome that is not known is never one that does not exist.
    pub fn of_step(&self, step_seq: i32) -> Option<&HeldStepValue> {
        match self.held.get(&step_seq) {
            Some(HeldOutcome::Recorded(outcome) | HeldOutcome::Read(outcome, _)) => Some(outcome),
            Some(HeldOutcome::NoValue) => None,
            Some(HeldOutcome::NotHeld(_)) | None => {
                panic!("graph engine: the outcome of step {step_seq} is used and was not read")
            }
        }
    }

    /// Whether [`Self::of_step`] can answer for the step `step_seq`.
    pub fn holds(&self, step_seq: i32) -> bool {
        match self.held.get(&step_seq) {
            Some(HeldOutcome::NoValue | HeldOutcome::Recorded(_) | HeldOutcome::Read(..)) => true,
            Some(HeldOutcome::NotHeld(_)) | None => false,
        }
    }

    /// The signal that the step `step_seq` took; `None` for a step that took none. The
    /// value of a signal wait has no stored bytes, so the slice never lets it go. Pure.
    pub fn signal_of(&self, step_seq: i32) -> Option<i64> {
        match self.held.get(&step_seq) {
            Some(
                HeldOutcome::Recorded(HeldStepValue::TookSignal { signal_seq })
                | HeldOutcome::Read(HeldStepValue::TookSignal { signal_seq }, _),
            ) => Some(*signal_seq),
            Some(_) | None => None,
        }
    }

    /// The size of the plain result of the step `step_seq`, also of one that is not in
    /// memory. Pure.
    pub fn plain_bytes_of(&self, step_seq: i32) -> PlainBytes {
        match self.held.get(&step_seq) {
            Some(HeldOutcome::Recorded(HeldStepValue::Succeeded(result))) => {
                PlainBytes::of_result(result)
            }
            Some(HeldOutcome::Read(_, size) | HeldOutcome::NotHeld(size)) => size.plain,
            Some(HeldOutcome::Recorded(_) | HeldOutcome::NoValue) | None => PlainBytes::NotKnown,
        }
    }

    /// Reads the sizes of the outcomes of `step_seqs` that this slice does not know, and in
    /// the same statement their values, as long as the values read and held stay within
    /// [`STATEMENT_VALUES_BYTES_MAXIMUM`]. Sends nothing when it knows all of them.
    /// [`LeafAnswer::LeafGone`]: a leaf of the values is gone, and the slice holds nothing
    /// more than before.
    ///
    /// Errors: the statement failed, or a row does not decode.
    pub async fn read_what_fits_in(
        &mut self,
        tx: &mut Transaction<'_>,
        ctx: &RootStartContext<'_>,
        step_seqs: &BTreeSet<i32>,
    ) -> Result<LeafAnswer<()>, BrokerError> {
        let not_known: Vec<i32> = step_seqs
            .iter()
            .copied()
            .filter(|step_seq| !self.held.contains_key(step_seq))
            .collect();
        let room = STATEMENT_VALUES_BYTES_MAXIMUM.saturating_sub(self.read_bytes);
        self.load_in(tx, ctx, &not_known, room).await
    }

    /// Reads the outcome of the step `step_seq` with its value, however large, when the
    /// slice does not hold it. Answers and errors as [`Self::read_what_fits_in`].
    pub async fn read_value_in(
        &mut self,
        tx: &mut Transaction<'_>,
        ctx: &RootStartContext<'_>,
        step_seq: i32,
    ) -> Result<LeafAnswer<()>, BrokerError> {
        if self.holds(step_seq) {
            return Ok(LeafAnswer::Answered(()));
        }
        self.load_in(tx, ctx, &[step_seq], usize::MAX).await
    }

    /// Reads the values of the first of `steps_left` that are not in memory, in one
    /// statement of at most [`STATEMENT_VALUES_BYTES_MAXIMUM`], or one larger value. The
    /// slice lets the values go that it read before, when both do not fit in that bound.
    /// The sizes of the steps are known ([`Self::read_what_fits_in`]). Answers and errors
    /// as there.
    pub async fn read_next_part_in(
        &mut self,
        tx: &mut Transaction<'_>,
        ctx: &RootStartContext<'_>,
        steps_left: impl Iterator<Item = i32>,
    ) -> Result<LeafAnswer<()>, BrokerError> {
        let not_held = steps_left.filter_map(|step_seq| match self.held.get(&step_seq) {
            Some(HeldOutcome::NotHeld(size)) => Some((step_seq, size.stored_bytes)),
            Some(HeldOutcome::NoValue | HeldOutcome::Recorded(_) | HeldOutcome::Read(..))
            | None => None,
        });
        let part = first_part_of_values(not_held);
        let part_bytes = part.iter().fold(0_usize, |bytes, step_seq| {
            bytes.saturating_add(self.stored_bytes_not_held(*step_seq))
        });
        if self.read_bytes.saturating_add(part_bytes) > STATEMENT_VALUES_BYTES_MAXIMUM {
            self.let_read_values_go();
        }
        self.load_in(tx, ctx, &part, usize::MAX).await
    }

    fn stored_bytes_not_held(&self, step_seq: i32) -> usize {
        match self.held.get(&step_seq) {
            Some(HeldOutcome::NotHeld(size)) => size.stored_bytes,
            Some(HeldOutcome::NoValue | HeldOutcome::Recorded(_) | HeldOutcome::Read(..))
            | None => 0,
        }
    }

    /// Frees the values that are copies of the rows, and keeps their sizes.
    fn let_read_values_go(&mut self) {
        for outcome in self.held.values_mut() {
            match outcome {
                HeldOutcome::Read(_, size) if size.stored_bytes > 0 => {
                    *outcome = HeldOutcome::NotHeld(*size);
                }
                HeldOutcome::Read(..)
                | HeldOutcome::NoValue
                | HeldOutcome::Recorded(_)
                | HeldOutcome::NotHeld(_) => {}
            }
        }
        self.read_bytes = 0;
    }

    /// Reads the outcomes of `step_seqs`, none of which the slice holds, with values of at
    /// most `most_bytes` together. Sends nothing for no step.
    async fn load_in(
        &mut self,
        tx: &mut Transaction<'_>,
        ctx: &RootStartContext<'_>,
        step_seqs: &[i32],
        most_bytes: usize,
    ) -> Result<LeafAnswer<()>, BrokerError> {
        if step_seqs.is_empty() {
            return Ok(LeafAnswer::Answered(()));
        }
        let load = Box::pin(load_step_values_in(tx, ctx, step_seqs, most_bytes));
        let LeafAnswer::Answered(mut found) = load.await? else {
            return Ok(LeafAnswer::LeafGone);
        };
        for step_seq in step_seqs {
            let outcome = match found.remove(step_seq) {
                Some(LoadedStepValue::Here(value, size)) => {
                    self.read_bytes = self.read_bytes.saturating_add(size.stored_bytes);
                    HeldOutcome::Read(value, size)
                }
                Some(LoadedStepValue::NotRead(size)) => HeldOutcome::NotHeld(size),
                None => HeldOutcome::NoValue,
            };
            let _not_held_before = self.held.insert(*step_seq, outcome);
        }
        Ok(LeafAnswer::Answered(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_step_with_no_outcome_has_none_and_a_recorded_outcome_is_held() {
        let mut outcomes = StepOutcomes::that_found_no_value_of(1);
        assert!(outcomes.of_step(1).is_none());
        let outcome = HeldStepValue::Succeeded(b"\x001".to_vec().into());
        outcomes.insert(2, outcome.clone());
        assert_eq!(outcomes.of_step(2), Some(&outcome));
    }

    #[test]
    fn a_refused_start_has_the_input_that_it_had_and_the_error_of_its_outcome() {
        let mut outcomes = StepOutcomes::default();
        outcomes.hold_refused_input(2, RefusedStepInput::Stored(b"\x001".to_vec()));
        let error = HeldStepError::as_stored("BOOM", None, None);
        outcomes.insert_refusal(2, error, b"error".to_vec().into());
        let refused = outcomes.refused_starts();
        let start = RefusedStart {
            input: RefusedStepInput::Stored(b"\x001"),
            error: b"error",
        };
        assert_eq!(refused, BTreeMap::from([(2, start)]));
    }

    #[test]
    #[should_panic(expected = "the outcome of step 3 is used and was not read")]
    fn an_outcome_that_was_not_read_is_no_missing_outcome() {
        let _outcome = StepOutcomes::default().of_step(3);
    }
}
