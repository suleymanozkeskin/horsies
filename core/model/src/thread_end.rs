//! What a thread of the core does before it ends.
//!
//! The language that hosts the core can hold something for a thread: Python holds a
//! thread state. It gives that back while the thread still runs. The destructor of a
//! thread-local is too late for this: the C library then clears the values that the
//! libraries keep for the thread. musl clears them in the order of their keys, so the
//! value of Python can be gone before a destructor of Rust runs.
//!
//! So a thread tells its end: its body runs in [`telling_its_end`], or the hooks of its
//! runtime are [`thread_begins`] and [`thread_ends`]. Code that holds something for the
//! thread leaves the work that gives it back ([`before_this_thread_ends`]). A thread that
//! does not tell its end refuses the work, so nothing is held for it.

use std::cell::RefCell;
use std::mem;

/// Gives back what its caller holds for the thread that runs it.
pub type WorkAtTheEnd = fn();

enum EndOfThread {
    /// Nothing runs before the thread ends, or it has run.
    NotTold,
    /// The thread runs this work before it ends, the newest first.
    Told(Vec<WorkAtTheEnd>),
}

thread_local! {
    static END: RefCell<EndOfThread> = const { RefCell::new(EndOfThread::NotTold) };
}

/// This thread does not tell its end, so it did not take the work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("this thread does not tell its end")]
pub struct EndNotTold;

/// Leaves `work` with this thread. The thread runs it once, after its body and before the
/// destructors of its thread-locals.
///
/// Errors: [`EndNotTold`]; `work` never runs.
pub fn before_this_thread_ends(work: WorkAtTheEnd) -> Result<(), EndNotTold> {
    END.try_with(|end| match &mut *end.borrow_mut() {
        EndOfThread::NotTold => Err(EndNotTold),
        EndOfThread::Told(waiting) => {
            waiting.push(work);
            Ok(())
        }
    })
    // The destructors of the thread-locals run.
    .unwrap_or(Err(EndNotTold))
}

/// The first code of a thread whose last code is [`thread_ends`]: the thread takes work
/// for its end. For the start hook of a runtime; another thread uses [`telling_its_end`].
pub fn thread_begins() {
    END.with_borrow_mut(|end| match end {
        EndOfThread::NotTold => *end = EndOfThread::Told(Vec::new()),
        EndOfThread::Told(_) => {}
    });
}

/// The last code of a thread that began with [`thread_begins`]: runs the work that was left
/// with the thread. The thread takes no more work.
pub fn thread_ends() {
    match END.with_borrow_mut(|end| mem::replace(end, EndOfThread::NotTold)) {
        EndOfThread::NotTold => {}
        EndOfThread::Told(waiting) => waiting.into_iter().rev().for_each(|work| work()),
    }
}

/// Runs `body`, the whole body of a thread, and then the work that was left with the
/// thread, also when `body` panics.
pub fn telling_its_end<T>(body: impl FnOnce() -> T) -> T {
    struct RunningBody;
    impl Drop for RunningBody {
        fn drop(&mut self) {
            thread_ends();
        }
    }

    thread_begins();
    let _running = RunningBody;
    body()
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, PoisonError};
    use std::thread;

    use super::*;

    /// What the code of one test did, in its order. Work is a plain function, so it writes
    /// to a static of its test.
    struct Lines(Mutex<Vec<&'static str>>);

    impl Lines {
        const fn new() -> Self {
            Self(Mutex::new(Vec::new()))
        }

        fn add(&self, line: &'static str) {
            let mut lines = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            lines.push(line);
        }

        fn taken(&self) -> Vec<&'static str> {
            mem::take(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
        }
    }

    #[test]
    fn the_work_runs_once_after_the_body_the_newest_first() {
        static LINES: Lines = Lines::new();
        let body = || {
            assert_eq!(before_this_thread_ends(|| LINES.add("first")), Ok(()));
            assert_eq!(before_this_thread_ends(|| LINES.add("second")), Ok(()));
            LINES.add("body");
        };
        let thread = thread::spawn(move || telling_its_end(body));
        thread.join().expect("the thread ends");
        assert_eq!(LINES.taken(), ["body", "second", "first"]);
    }

    #[test]
    fn the_work_runs_before_the_destructors_of_the_thread_locals() {
        static LINES: Lines = Lines::new();
        struct ThreadLocal;
        impl Drop for ThreadLocal {
            fn drop(&mut self) {
                LINES.add("destructor");
                let refused = before_this_thread_ends(|| LINES.add("too late"));
                assert_eq!(refused, Err(EndNotTold));
            }
        }
        thread_local! {
            static VALUE: ThreadLocal = const { ThreadLocal };
        }

        let body = || {
            VALUE.with(|_made| ());
            assert_eq!(before_this_thread_ends(|| LINES.add("work")), Ok(()));
        };
        let thread = thread::spawn(move || telling_its_end(body));
        thread.join().expect("the thread ends");
        assert_eq!(LINES.taken(), ["work", "destructor"]);
    }

    #[test]
    fn a_thread_that_does_not_tell_its_end_takes_no_work() {
        static LINES: Lines = Lines::new();
        let thread = thread::spawn(|| before_this_thread_ends(|| LINES.add("work")));
        let refused = thread.join().expect("the thread ends");
        assert_eq!(refused, Err(EndNotTold));
        assert!(LINES.taken().is_empty());
    }

    #[test]
    fn a_body_that_panics_leaves_its_work_too() {
        static LINES: Lines = Lines::new();
        let body = || {
            assert_eq!(before_this_thread_ends(|| LINES.add("work")), Ok(()));
            std::panic::resume_unwind(Box::new("the planned panic"));
        };
        let thread = thread::spawn(move || telling_its_end(body));
        assert!(thread.join().is_err(), "the panic ends the thread");
        assert_eq!(LINES.taken(), ["work"]);
    }

    #[test]
    fn the_work_itself_leaves_no_more_work() {
        static LINES: Lines = Lines::new();
        fn leaves_more() {
            LINES.add("work");
            let refused = before_this_thread_ends(|| LINES.add("more"));
            assert_eq!(refused, Err(EndNotTold));
        }
        let body = || assert_eq!(before_this_thread_ends(leaves_more), Ok(()));
        let thread = thread::spawn(move || telling_its_end(body));
        thread.join().expect("the thread ends");
        assert_eq!(LINES.taken(), ["work"]);
    }
}
