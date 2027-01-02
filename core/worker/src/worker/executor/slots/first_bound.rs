//! The first bound of a set of bounds, with no look at each of them.
//!
//! A slot waits for the next frame of its child until the first bound of an
//! occupant. It asks for that time once for each frame, and a shared child can
//! have a thousand occupants whose bounds are minutes away. So the slot keeps a
//! time before which none is due, and it looks at the whole set only when that
//! time comes near.

use tokio::time::Instant;

/// What is known about the first bound of a set.
///
/// Each bound that the set gets is noted here, and each bound that moves. A
/// bound that leaves the set is not: the kept time is then earlier than the
/// first bound, and never later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FirstBound {
    /// The next question looks at the whole set.
    NotKnown,
    /// No bound of the set is due before this time.
    NotBefore(Instant),
}

impl FirstBound {
    /// A bound of the set is due at `due` from now on.
    pub fn note(&mut self, due: Instant) {
        *self = match *self {
            Self::NotKnown => Self::NotKnown,
            Self::NotBefore(at) => Self::NotBefore(at.min(due)),
        };
    }

    /// The first bound of `bounds`, which are all bounds of the set, or `until`
    /// when that is earlier. `None`: the set has no bound. It reads one bound
    /// when the kept time is not before `until`, and all of them otherwise.
    pub fn due_until(
        &mut self,
        until: Instant,
        mut bounds: impl Iterator<Item = Instant>,
    ) -> Option<Instant> {
        let any = bounds.next()?;
        match *self {
            Self::NotBefore(at) if at >= until => Some(until),
            Self::NotBefore(_) | Self::NotKnown => {
                let first = bounds.fold(any, Instant::min);
                *self = Self::NotBefore(first);
                Some(first.min(until))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::time::Duration;

    use super::*;

    const LOOK: Duration = Duration::from_secs(1);

    /// The answer of a look at every bound.
    fn by_a_walk(bounds: &[Instant], until: Instant) -> Option<Instant> {
        bounds.iter().min().map(|first| (*first).min(until))
    }

    /// The numbers of a fixed sequence (SplitMix64), so that a failure repeats.
    struct Numbers(u64);

    impl Numbers {
        fn below(&mut self, limit: u64) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mixed = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (mixed ^ (mixed >> 31)) % limit
        }
    }

    /// Occupants come, leave and get other bounds, earlier and later ones, while
    /// the time goes on. At each step the answer is the one of a walk over all.
    #[test]
    fn each_answer_is_the_answer_of_a_walk() {
        let mut numbers = Numbers(7);
        for _history in 0..200 {
            let mut now = Instant::now();
            let mut first_bound = FirstBound::NotKnown;
            let mut bounds: Vec<Instant> = Vec::new();
            for _step in 0..300 {
                now += Duration::from_millis(numbers.below(400));
                let due = now + Duration::from_millis(numbers.below(5_000));
                let at = usize::try_from(numbers.below(1_000)).expect("a small number");
                match (numbers.below(4), bounds.len()) {
                    (0 | 1, _) | (_, 0) => {
                        bounds.push(due);
                        first_bound.note(due);
                    }
                    (2, length) => {
                        bounds[at % length] = due;
                        first_bound.note(due);
                    }
                    (_, length) => {
                        let _left = bounds.swap_remove(at % length);
                    }
                }
                let until = now + LOOK;
                assert_eq!(
                    first_bound.due_until(until, bounds.iter().copied()),
                    by_a_walk(&bounds, until)
                );
            }
        }
    }

    /// While every bound is later than the look, each question after the first
    /// one reads one bound of a set of any size, also when bounds come and go.
    #[test]
    fn a_question_reads_one_bound_while_none_is_near() {
        for size in [10_u64, 1_000] {
            let now = Instant::now();
            let far = now + 60 * LOOK;
            let mut bounds: Vec<Instant> = (0..size)
                .map(|later| far + Duration::from_millis(later))
                .collect();
            let mut first_bound = FirstBound::NotKnown;
            let reads_of_a_question = |bounds: &[Instant], first_bound: &mut FirstBound| {
                let read = Cell::new(0);
                let counted = bounds.iter().map(|bound| {
                    read.set(read.get() + 1);
                    *bound
                });
                assert_eq!(first_bound.due_until(now + LOOK, counted), Some(now + LOOK));
                read.get()
            };
            assert_eq!(
                u64::try_from(reads_of_a_question(&bounds, &mut first_bound)),
                Ok(size)
            );
            for _frame in 0..20 {
                let _ended = bounds.remove(0);
                let comes = far + LOOK;
                bounds.push(comes);
                first_bound.note(comes);
                assert_eq!(reads_of_a_question(&bounds, &mut first_bound), 1);
            }
        }
    }

    #[test]
    fn a_set_with_no_bound_gives_none() {
        let now = Instant::now();
        for mut first_bound in [FirstBound::NotKnown, FirstBound::NotBefore(now)] {
            assert_eq!(first_bound.due_until(now + LOOK, std::iter::empty()), None);
        }
    }
}
