//! The mark of whose code a host loop runs now, in memory that the code of
//! the host can write itself.
//!
//! A host marks each piece of task code that its loop runs. A JavaScript host
//! does that at each continuation after an `await`, so a mark is a write into
//! this memory and no call into the core. The watch of the loop reads the
//! mark at each of its passes.
//!
//! The cell is five words of 32 bits:
//! - The state: a [`HolderCode`], plus [`HOLDER_VERSION_STEP`] times the
//!   version of the id. The version comes round after 2^30 ids.
//! - Four words with the id of the run or the wake-up, in the order of the
//!   digits of its text form: the first word has the first eight.
//!
//! The rule of the writer, so that no read takes a part of one id and a part
//! of another:
//! - Only one thread writes at a time.
//! - To hold an id that the words do not have, it goes to the next version
//!   and writes the state with [`HolderCode::BeingWritten`], then the four
//!   words, then the state with the code of the holder.
//! - To hold the id that the words have, or to hold nothing, it writes the
//!   state alone.
//! - Each write is atomic, and a reader that sees it sees each write before
//!   it: `Release` in Rust, `Atomics.store` in JavaScript.

use std::sync::atomic::{AtomicU32, Ordering};

use uuid::Uuid;

/// The run or the wake-up whose code a host loop runs now, as one read of
/// the watch found it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LoopHolder {
    NoRun,
    /// The run of this task.
    Run(Uuid),
    /// The wake-up of this workflow run.
    WakeUp(Uuid),
    /// The mark changed during the read, so the loop ran more than one piece
    /// of code.
    Changed,
}

/// What the state of a [`HolderCell`] says about its id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum HolderCode {
    /// The loop runs code of no run and of no wake-up.
    NoRun = 0,
    /// The loop runs code of the run of the task with this id.
    Run = 1,
    /// The loop runs code of the wake-up of the workflow run with this id.
    WakeUp = 2,
    /// The writer puts another id into the words.
    BeingWritten = 3,
}

/// What the state grows by for each new id. The codes are the numbers below
/// it.
pub const HOLDER_VERSION_STEP: u32 = 4;

impl HolderCode {
    /// The number of this code in a state.
    pub const fn number(self) -> u32 {
        self as u32
    }

    /// The code in `state`. Pure.
    const fn of_state(state: u32) -> Self {
        const NO_RUN: u32 = HolderCode::NoRun.number();
        const RUN: u32 = HolderCode::Run.number();
        const WAKE_UP: u32 = HolderCode::WakeUp.number();
        match state % HOLDER_VERSION_STEP {
            NO_RUN => Self::NoRun,
            RUN => Self::Run,
            WAKE_UP => Self::WakeUp,
            _ => Self::BeingWritten,
        }
    }
}

/// The mark. The module names its words and the rule of its writer.
#[derive(Debug, Default)]
#[repr(C)]
pub struct HolderCell {
    state: AtomicU32,
    id: [AtomicU32; 4],
}

impl HolderCell {
    /// The length of the cell in memory.
    pub const BYTES: usize = std::mem::size_of::<Self>();

    /// The memory of the cell, for a host whose code writes it. It is valid
    /// as long as the cell lives.
    pub const fn as_ptr(&self) -> *mut u32 {
        std::ptr::from_ref(self).cast_mut().cast()
    }

    /// Marks code of the run of the task `task_id`. The caller is the one
    /// writer.
    pub(super) fn hold_run(&self, task_id: Uuid) {
        self.hold(HolderCode::Run, task_id);
    }

    /// Marks code of the wake-up of the workflow run `workflow_run_id`. The
    /// caller is the one writer.
    pub(super) fn hold_wake_up(&self, workflow_run_id: Uuid) {
        self.hold(HolderCode::WakeUp, workflow_run_id);
    }

    /// Marks code of no run and of no wake-up. The caller is the one writer.
    pub(super) fn release(&self) {
        self.write_state(self.version(), HolderCode::NoRun);
    }

    /// Runs `between`, and gives the holder that the cell had before it and
    /// after it, with what `between` gave. When the two are not the same
    /// mark, the holder is [`LoopHolder::Changed`]. Any thread can read.
    pub(super) fn read_around<T>(&self, between: impl FnOnce() -> T) -> (LoopHolder, T) {
        let state = self.state.load(Ordering::Acquire);
        let id = self.id();
        let given = between();
        // A word of a later id makes the state of that id visible here: the
        // load of the word was `Acquire`.
        let same = self.state.load(Ordering::Acquire) == state;
        let holder = match (same, HolderCode::of_state(state)) {
            (false, _) | (true, HolderCode::BeingWritten) => LoopHolder::Changed,
            (true, HolderCode::NoRun) => LoopHolder::NoRun,
            (true, HolderCode::Run) => LoopHolder::Run(id),
            (true, HolderCode::WakeUp) => LoopHolder::WakeUp(id),
        };
        (holder, given)
    }

    fn hold(&self, code: HolderCode, id: Uuid) {
        let version = match self.id() == id {
            true => self.version(),
            false => self.write_id(id),
        };
        self.write_state(version, code);
    }

    /// Puts `id` into the words, and gives its version. The state is
    /// [`HolderCode::BeingWritten`] then.
    fn write_id(&self, id: Uuid) -> u32 {
        let version = self.version().wrapping_add(HOLDER_VERSION_STEP);
        self.write_state(version, HolderCode::BeingWritten);
        for (word, digits) in self.id.iter().zip(words_of(id)) {
            word.store(digits, Ordering::Release);
        }
        version
    }

    fn write_state(&self, version: u32, code: HolderCode) {
        self.state.store(version + code.number(), Ordering::Release);
    }

    /// The version of the id in the words, as it stands in the state.
    fn version(&self) -> u32 {
        let state = self.state.load(Ordering::Acquire);
        state - state % HOLDER_VERSION_STEP
    }

    fn id(&self) -> Uuid {
        let words = self.id.each_ref().map(|word| word.load(Ordering::Acquire));
        Uuid::from_u128(
            words
                .into_iter()
                .fold(0, |id, word| (id << u32::BITS) | u128::from(word)),
        )
    }
}

/// The four words of `id`, each with eight digits of its text form. Pure.
fn words_of(id: Uuid) -> [u32; 4] {
    let (high, low) = id.as_u64_pair();
    let [first, second] = halves_of(high);
    let [third, fourth] = halves_of(low);
    [first, second, third, fourth]
}

/// The upper and the lower 32 bits of `number`. Pure.
const fn halves_of(number: u64) -> [u32; 2] {
    [(number >> u32::BITS) as u32, number as u32]
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;

    use super::*;

    const ID: Uuid = Uuid::from_u128(0x0192_f3b4_5c6d_7e8f_9a0b_1c2d_3e4f_5a6b);
    const OTHER_ID: Uuid = Uuid::from_u128(0x0192_f3b4_5c6d_7e8f_8a0b_1c2d_3e4f_5a6c);

    fn read(cell: &HolderCell) -> LoopHolder {
        cell.read_around(|| ()).0
    }

    /// The words as a host that writes the memory finds them.
    fn words(cell: &HolderCell) -> [u32; 5] {
        // SAFETY: the pointer is the one of a live cell of five words, and no
        // other thread has the cell.
        unsafe { cell.as_ptr().cast::<[u32; 5]>().read() }
    }

    #[test]
    fn a_new_cell_holds_nothing() {
        let cell = HolderCell::default();
        assert_eq!(read(&cell), LoopHolder::NoRun);
        assert_eq!(words(&cell), [0; 5]);
        assert_eq!(HolderCell::BYTES, 20);
    }

    /// The layout that the code of a host writes: the TypeScript client has
    /// the same words for the same id (`loop_marks.test.ts`).
    #[test]
    fn the_words_are_the_state_and_the_digits_of_the_id_in_their_order() {
        let cell = HolderCell::default();
        cell.hold_run(ID);
        let digits = [0x0192_f3b4, 0x5c6d_7e8f, 0x9a0b_1c2d, 0x3e4f_5a6b];
        let [state, id @ ..] = words(&cell);
        assert_eq!(state, HOLDER_VERSION_STEP + HolderCode::Run.number());
        assert_eq!(id, digits);
    }

    #[test]
    fn a_read_gives_the_held_run_or_wake_up_until_the_release() {
        let cell = HolderCell::default();
        cell.hold_run(ID);
        assert_eq!(read(&cell), LoopHolder::Run(ID));
        cell.hold_wake_up(OTHER_ID);
        assert_eq!(read(&cell), LoopHolder::WakeUp(OTHER_ID));
        cell.release();
        assert_eq!(read(&cell), LoopHolder::NoRun);
    }

    /// The same id again is one write of the state: the version stays.
    #[test]
    fn a_hold_of_the_id_in_the_words_writes_the_state_alone() {
        let cell = HolderCell::default();
        cell.hold_run(ID);
        let held = words(&cell);
        cell.release();
        cell.hold_run(ID);
        assert_eq!(words(&cell), held);
        cell.hold_run(OTHER_ID);
        assert_eq!(
            words(&cell)[0],
            2 * HOLDER_VERSION_STEP + HolderCode::Run.number()
        );
    }

    #[test]
    fn a_mark_that_changes_during_the_read_is_no_holder() {
        let cell = HolderCell::default();
        cell.hold_run(ID);
        for change in [
            |cell: &HolderCell| cell.hold_run(OTHER_ID),
            |cell: &HolderCell| cell.release(),
            |cell: &HolderCell| cell.hold_wake_up(OTHER_ID),
        ] {
            cell.hold_run(ID);
            assert_eq!(
                cell.read_around(|| change(&cell)),
                (LoopHolder::Changed, ())
            );
        }
    }

    /// The loop went on with the same run during the read.
    #[test]
    fn a_mark_that_is_back_at_the_end_of_the_read_is_the_holder() {
        let cell = HolderCell::default();
        cell.hold_run(ID);
        let (holder, given) = cell.read_around(|| {
            cell.release();
            cell.hold_run(ID);
            7
        });
        assert_eq!((holder, given), (LoopHolder::Run(ID), 7));
    }

    /// Another run held the loop during the read, and the first one again at
    /// its end: the version tells.
    #[test]
    fn another_holder_inside_the_read_is_seen() {
        let cell = HolderCell::default();
        cell.hold_run(ID);
        let (holder, ()) = cell.read_around(|| {
            cell.hold_run(OTHER_ID);
            cell.hold_run(ID);
        });
        assert_eq!(holder, LoopHolder::Changed);
    }

    #[test]
    fn a_read_while_the_id_is_written_is_no_holder() {
        let cell = HolderCell::default();
        cell.hold_run(ID);
        let version = cell.write_id(OTHER_ID);
        assert_eq!(read(&cell), LoopHolder::Changed);
        cell.write_state(version, HolderCode::Run);
        assert_eq!(read(&cell), LoopHolder::Run(OTHER_ID));
    }

    #[test]
    fn the_version_comes_round_after_its_highest_number() {
        let cell = HolderCell::default();
        cell.write_state(u32::MAX - 3, HolderCode::NoRun);
        cell.hold_run(ID);
        assert_eq!(words(&cell)[0], HolderCode::Run.number());
        assert_eq!(read(&cell), LoopHolder::Run(ID));
    }

    /// Two ids that differ in each word, written in turns on one thread: a
    /// reader on another thread gives one of them or no holder, never a
    /// mixture.
    #[test]
    fn a_reader_beside_the_writer_never_sees_a_mixture() {
        const WRITES: usize = 200_000;
        let ids = [Uuid::from_u128(u128::MAX), Uuid::from_u128(1)];
        let cell = Arc::new(HolderCell::default());
        let done = Arc::new(AtomicBool::new(false));
        let writer = {
            let (cell, done) = (Arc::clone(&cell), Arc::clone(&done));
            std::thread::spawn(move || {
                for turn in 0..WRITES {
                    cell.hold_run(ids[turn % 2]);
                }
                done.store(true, Ordering::Release);
            })
        };
        while !done.load(Ordering::Acquire) {
            match read(&cell) {
                LoopHolder::NoRun | LoopHolder::Changed => {}
                LoopHolder::Run(id) => assert!(ids.contains(&id), "{id}"),
                LoopHolder::WakeUp(id) => panic!("no wake-up was held: {id}"),
            }
        }
        writer.join().expect("the writer ends");
        assert_eq!(read(&cell), LoopHolder::Run(ids[1]));
    }
}
