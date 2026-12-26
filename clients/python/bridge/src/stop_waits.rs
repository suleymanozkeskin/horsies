//! The waits for a stop request that an async body has open.
//!
//! The list is behind a Rust lock, and no Python code runs while the lock is
//! held: neither a call of a future nor the drop of one. Python code can give
//! the GIL to another thread. When that thread then waits for the lock, it
//! holds the GIL that the first thread needs, and both stay.

use std::sync::{Mutex, MutexGuard, PoisonError};

use pyo3::prelude::*;

/// The list of the waits, or the fact that the body ended.
enum Waits {
    /// The body runs: the asyncio futures of its waits. An ended one leaves
    /// the list at the next wait.
    OfRunningBody(Vec<Py<PyAny>>),
    /// The body ended: it takes no wait any more.
    BodyEnded,
}

/// Whether the list took a wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitTaken {
    /// The body runs, and the wait is in its list.
    Kept,
    /// The body ended before: the caller cancels the wait.
    BodyEnded,
}

/// The open waits of one attempt.
pub struct StopWaits {
    waits: Mutex<Waits>,
}

impl StopWaits {
    pub fn of_running_body() -> Self {
        Self {
            waits: Mutex::new(Waits::OfRunningBody(Vec::new())),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Waits> {
        // Each change of the waits is one step; a panic while they were locked left valid waits.
        self.waits.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Keep `wait` while the body runs, and forget the waits that ended: a
    /// body can wait many times. A wait that ends during this call stays in the
    /// list until the next one.
    pub fn keep(&self, py: Python<'_>, wait: &Bound<'_, PyAny>) -> WaitTaken {
        let mut known: Vec<Py<PyAny>> = match &mut *self.lock() {
            Waits::OfRunningBody(open) => {
                if open.is_empty() {
                    open.push(wait.clone().unbind());
                    return WaitTaken::Kept;
                }
                open.iter().map(|one| one.clone_ref(py)).collect()
            }
            Waits::BodyEnded => return WaitTaken::BodyEnded,
        };
        // Check `done()` and drop still-alive clones outside the lock.
        // `known` retains one strong reference per ended wait, so removing them
        // from `open` under the lock only decrements refcount (>= 2 -> >= 1)
        // and never triggers `__del__` while the lock is held.
        known.retain(|one| is_done(one.bind(py)));
        let taken = match &mut *self.lock() {
            Waits::OfRunningBody(open) => {
                if !known.is_empty() {
                    open.retain(|one| !known.iter().any(|done| done.as_ptr() == one.as_ptr()));
                }
                open.push(wait.clone().unbind());
                WaitTaken::Kept
            }
            Waits::BodyEnded => WaitTaken::BodyEnded,
        };
        drop(known);
        taken
    }

    /// The body ended: the waits that were open, for the caller to cancel. A
    /// later wait is not kept.
    pub fn end(&self) -> Vec<Py<PyAny>> {
        let waits = std::mem::replace(&mut *self.lock(), Waits::BodyEnded);
        match waits {
            Waits::OfRunningBody(open) => open,
            Waits::BodyEnded => Vec::new(),
        }
    }
}

/// Whether the asyncio future `wait` ended. A future that cannot say so is
/// kept as open: a second cancel changes nothing.
fn is_done(wait: &Bound<'_, PyAny>) -> bool {
    wait.call_method0(pyo3::intern!(wait.py(), "done"))
        .and_then(|done| done.is_truthy())
        .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pyo3::types::{PyCFunction, PyDict, PyTuple};

    use super::*;

    /// A future that reports when Python runs its code: in `done()` and in its
    /// drop.
    const REPORTING_FUTURE: &std::ffi::CStr = c"
class ReportingFuture:
    def __init__(self, report, is_done):
        self.report, self.is_done = report, is_done

    def done(self):
        self.report('done')
        return self.is_done

    def __del__(self):
        self.report('drop')
";

    /// Another thread can take the lock while the code of a future runs. The
    /// test asks for the lock inside that code, on the same thread.
    #[test]
    fn no_code_of_a_future_runs_while_the_list_is_locked() {
        Python::initialize();
        let waits = Arc::new(StopWaits::of_running_body());
        let seen: Arc<Mutex<Vec<(String, bool)>>> = Arc::default();
        Python::attach(|py| -> PyResult<()> {
            let names = PyDict::new(py);
            py.run(REPORTING_FUTURE, Some(&names), None)?;
            let class = names
                .get_item("ReportingFuture")?
                .expect("the program defines it");
            let (watched, record) = (Arc::clone(&waits), Arc::clone(&seen));
            let report = PyCFunction::new_closure(
                py,
                None,
                None,
                move |arguments: &Bound<'_, PyTuple>, _: Option<&Bound<'_, PyDict>>| {
                    let what: String = arguments.get_item(0)?.extract()?;
                    let is_free = watched.waits.try_lock().is_ok();
                    record.lock().expect("the record").push((what, is_free));
                    PyResult::Ok(())
                },
            )?;
            let ended = class.call1((&report, true))?;
            assert_eq!(waits.keep(py, &ended), WaitTaken::Kept);
            drop(ended);
            let open = class.call1((&report, false))?;
            assert_eq!(waits.keep(py, &open), WaitTaken::Kept);
            let left = waits.end();
            assert_eq!(left.len(), 1, "the ended wait left the list");
            assert_eq!(left[0].as_ptr(), open.as_ptr());
            assert_eq!(waits.keep(py, &open), WaitTaken::BodyEnded);
            Ok(())
        })
        .expect("the program runs");
        let seen = seen.lock().expect("the record");
        for what in ["done", "drop"] {
            assert!(seen.iter().any(|(name, _)| name == what), "no {what}");
        }
        assert!(seen.iter().all(|(_, is_free)| *is_free), "{seen:?}");
    }

    #[test]
    fn f_i09_stop_waits_keep_allocates_at_most_one_vec() {
        Python::initialize();
        let waits = StopWaits::of_running_body();
        Python::attach(|py| -> PyResult<()> {
            let ns = PyDict::new(py);
            py.run(
                c"class F:\n    def __init__(self, d): self._d = d\n    def done(self): return self._d\n",
                Some(&ns),
                None,
            )?;
            let cls = ns.get_item("F")?.expect("F");
            for i in 0..10 {
                let f = cls.call1((i % 2 == 0,))?;
                assert_eq!(waits.keep(py, &f), WaitTaken::Kept);
            }
            let next = cls.call1((false,))?;
            let (taken, stats) = crate::efficiency_counts::measure_allocs(|| waits.keep(py, &next));
            assert_eq!(taken, WaitTaken::Kept);
            assert!(
                stats.allocs <= 1,
                "F-I09: StopWaits::keep made {} Rust heap allocations (known + ended + gone + alive Vecs)",
                stats.allocs
            );
            Ok(())
        })
        .expect("stop waits keep test");
    }
}
