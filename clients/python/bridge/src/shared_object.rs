//! A Python object that threads share behind a Rust lock.

use std::sync::{Mutex, PoisonError};

use pyo3::prelude::*;

/// Keep `object` in `slot`, and drop the object that was there after the lock
/// is free. That drop can run Python code (`__del__`), which can give the GIL
/// to another thread. When that thread waits for the lock, it holds the GIL, so
/// a drop under the lock would keep both threads for ever.
pub fn replace_shared(slot: &Mutex<Option<Py<PyAny>>>, object: &Bound<'_, PyAny>) {
    let earlier = slot
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .replace(object.clone().unbind());
    drop(earlier);
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pyo3::types::{PyCFunction, PyDict, PyTuple};

    use super::*;

    const REPORTS_ITS_DROP: &std::ffi::CStr = c"
class ReportsItsDrop:
    def __init__(self, report):
        self.report = report

    def __del__(self):
        self.report()
";

    /// The code of the drop asks for the lock, on the same thread.
    #[test]
    fn the_earlier_object_is_dropped_when_the_lock_is_free() {
        Python::initialize();
        let slot: Arc<Mutex<Option<Py<PyAny>>>> = Arc::default();
        let was_free: Arc<Mutex<Vec<bool>>> = Arc::default();
        Python::attach(|py| -> PyResult<()> {
            let names = PyDict::new(py);
            py.run(REPORTS_ITS_DROP, Some(&names), None)?;
            let class = names
                .get_item("ReportsItsDrop")?
                .expect("the program defines it");
            let (watched, record) = (Arc::clone(&slot), Arc::clone(&was_free));
            let report = PyCFunction::new_closure(
                py,
                None,
                None,
                move |_: &Bound<'_, PyTuple>, _: Option<&Bound<'_, PyDict>>| {
                    let is_free = watched.try_lock().is_ok();
                    record.lock().expect("the record").push(is_free);
                    PyResult::Ok(())
                },
            )?;
            let first = class.call1((&report,))?;
            replace_shared(&slot, &first);
            drop(first);
            replace_shared(&slot, &py.None().into_bound(py));
            Ok(())
        })
        .expect("the program runs");
        assert_eq!(*was_free.lock().expect("the record"), [true]);
    }
}
