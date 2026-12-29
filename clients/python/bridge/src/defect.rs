//! Defect conversion across the PyO3 boundary.
//!
//! `perennial-core` raises programmer defects and unrecoverable failures as
//! `PerennialDefect` panic payloads. Every PyO3 entry catches panics via
//! `catch_defect` or `bridge::guard`, converts the payload with
//! `perennial_core::refusal::defect_of_panic`, and raises the Python
//! `PerennialDefect` class registered through `set_defect_class` (falling back
//! to `CoreDefect`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::any::Any;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Mutex, PoisonError};

use perennial_core::refusal::{defect_of_panic, CoreComponent, DefectSubject, PerennialDefect};
use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyTypeError};
use pyo3::prelude::*;

use crate::shared_object::replace_shared;

create_exception!(
    perennial._core,
    CoreDefect,
    PyException,
    "Unrecoverable defect raised by perennial-core across the PyO3 boundary."
);

static DEFECT_CLASS: Mutex<Option<Py<PyAny>>> = Mutex::new(None);

/// Register the Python `PerennialDefect` exception class used when core raises
/// a defect across the PyO3 boundary.
#[pyfunction]
pub fn set_defect_class(py: Python<'_>, cls: &Bound<'_, PyAny>) -> PyResult<()> {
    let base = py.get_type::<pyo3::exceptions::PyBaseException>();
    let is_sub = py
        .import("builtins")?
        .getattr("issubclass")?
        .call1((cls, base))?
        .is_truthy()
        .unwrap_or(false);
    if !is_sub {
        return Err(PyTypeError::new_err(
            "defect class must be a subclass of BaseException",
        ));
    }
    replace_shared(&DEFECT_CLASS, cls);
    Ok(())
}

/// Convert a core `PerennialDefect` into a Python `PyErr` (`PerennialDefect` if
/// registered, otherwise `CoreDefect` with `subject` and `cause` attributes).
pub fn defect_py_err(py: Python<'_>, defect: &PerennialDefect) -> PyErr {
    custom_defect_py_err(py, &defect.subject.text(), &defect.cause.text())
}

/// Build a Python `PerennialDefect` (or `CoreDefect`) `PyErr` from subject and
/// cause text.
pub fn custom_defect_py_err(py: Python<'_>, subject: &str, cause: &str) -> PyErr {
    let registered = DEFECT_CLASS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
        .map(|cls| cls.clone_ref(py));
    if let Some(cls) = registered {
        match cls.bind(py).call1((subject, cause)) {
            Ok(instance) => return PyErr::from_value(instance),
            Err(err) => return err,
        }
    }
    let err = CoreDefect::new_err((subject.to_owned(), cause.to_owned()));
    let value = err.value(py);
    let _set_subject = value.setattr("subject", subject);
    let _set_cause = value.setattr("cause", cause);
    err
}

/// Convert a caught Rust panic payload into a `PerennialDefect` using the core
/// defect converter.
pub fn panic_to_defect(payload: Box<dyn Any + Send>, component: CoreComponent) -> PerennialDefect {
    defect_of_panic(payload, DefectSubject::Component(component))
}

/// Run a synchronous closure at the PyO3 boundary, converting any Rust panic
/// (including `PerennialDefect::raise`) into `PerennialDefect` / `CoreDefect`.
pub fn catch_defect<T>(
    py: Python<'_>,
    component: CoreComponent,
    f: impl FnOnce() -> PyResult<T>,
) -> PyResult<T> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(result) => result,
        Err(payload) => {
            let defect = panic_to_defect(payload, component);
            Err(defect_py_err(py, &defect))
        }
    }
}

/// Register `CoreDefect` and `set_defect_class` on `perennial._core`.
pub fn add_defect(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = module.py();
    let core_defect_ty = py.get_type::<CoreDefect>();
    let locals = pyo3::types::PyDict::new(py);
    locals.set_item("CoreDefect", &core_defect_ty)?;
    py.run(
        c"
def _get_subject(self):
    if 'subject' in self.__dict__:
        return self.__dict__['subject']
    return self.args[0] if len(self.args) >= 1 else ''
def _get_cause(self):
    if 'cause' in self.__dict__:
        return self.__dict__['cause']
    return self.args[1] if len(self.args) >= 2 else ''
CoreDefect.subject = property(_get_subject)
CoreDefect.cause = property(_get_cause)
",
        None,
        Some(&locals),
    )?;
    module.add("CoreDefect", core_defect_ty)?;
    module.add_function(wrap_pyfunction!(set_defect_class, module)?)?;
    Ok(())
}
