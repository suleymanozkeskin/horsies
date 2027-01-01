//! The Python thread state of a thread of the core.
//!
//! Python did not start these threads, so such a thread has no thread state.
//! Each attach of it then makes one, maps a stack for its first Python frame, and
//! drops both at its end. An async task attaches three times and a blocking one
//! once: in a child that runs short tasks this took a third of the processor time.
//!
//! So a thread of the core keeps the state that its first [`attach`] makes, and gives it
//! back before it ends. The core tells that end ([`perennial_core::thread_end`]). A thread
//! that does not tell it keeps nothing: each attach of it makes a state, as Python does.
//!
//! No destructor gives a state back. When the destructors of a thread run, musl can have
//! cleared the value by which Python finds the state of the thread, and Python ends the
//! process when a thread releases a state that Python does not find.
//!
//! What Python holds for a thread that keeps its state outlives the call:
//!
//! - A `threading.local` value stays for the code that comes next, as on each
//!   thread of a pool.
//! - A context variable must not stay, so [`call_app_code`] gives each call of
//!   code of the app a context of its own.
//!
//! A thread that Python started keeps the state and the context that it has.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::cell::Cell;

use perennial_core::thread_end::{before_this_thread_ends, EndNotTold};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyTuple;

/// Whether this thread keeps its Python thread state between two attaches. Python counts
/// the users of a state, and drops it when the last count is given back.
#[derive(Clone, Copy)]
enum StateOfThread {
    /// The thread holds no count of its own.
    NotKept,
    /// The thread holds one count, from its first [`attach`] to its end.
    Kept,
}

thread_local! {
    static STATE: Cell<StateOfThread> = const { Cell::new(StateOfThread::NotKept) };
}

/// Keeps the state of the attached thread until the thread ends. A thread that does not
/// tell its end keeps nothing.
fn keep_the_state(_py: Python<'_>) {
    match before_this_thread_ends(give_the_state_back) {
        Ok(()) => {
            // SAFETY: the thread is attached. `give_the_state_back` releases this count, on
            // the same thread.
            let _it_was_attached = unsafe { ffi::PyGILState_Ensure() };
            STATE.set(StateOfThread::Kept);
        }
        Err(EndNotTold) => {}
    }
}

/// The thread ends: it gives back the count of [`keep_the_state`], and Python drops the
/// state. An interpreter that ended before has dropped the states of its threads.
fn give_the_state_back() {
    let _interpreter_ran = attach_once(|_py| {
        // SAFETY: the thread is attached, and this is the count that `keep_the_state` took.
        // The attach holds another one, so the state goes at the end of it and not under it.
        unsafe { ffi::PyGILState_Release(ffi::PyGILState_STATE::PyGILState_LOCKED) }
    });
    STATE.set(StateOfThread::NotKept);
}

/// [`attach`] with a thread state for this call only, when the thread has none.
/// For a thread that attaches seldom.
#[expect(
    clippy::disallowed_methods,
    reason = "the one place that attaches; every other one chooses `attach` or `attach_once`"
)]
pub(crate) fn attach_once<T>(work: impl for<'py> FnOnce(Python<'py>) -> T) -> Option<T> {
    Python::try_attach(work)
}

/// Attaches this thread to Python, runs `work` and detaches it. A thread of the
/// core that tells its end keeps the thread state that its first call makes.
///
/// `None`: the interpreter ends, and `work` did not run.
pub(crate) fn attach<T>(work: impl for<'py> FnOnce(Python<'py>) -> T) -> Option<T> {
    let is_new_to_python = !keeps_its_state()
        && RunningInterpreter::now().is_some_and(|python| !python.has_a_state_of_this_thread());
    attach_once(|py| {
        if is_new_to_python {
            keep_the_state(py);
        }
        work(py)
    })
}

/// The interpreter ran at the call of [`Self::now`]. Only through this value a thread
/// asks for its state: at its end Python takes back the key of the thread states, and
/// the threads of the core live on.
struct RunningInterpreter(());

impl RunningInterpreter {
    /// `None`: the interpreter did not start, or it ends.
    fn now() -> Option<Self> {
        // SAFETY: Python answers this at any time.
        match unsafe { ffi::Py_IsInitialized() } {
            0 => None,
            _ => Some(Self(())),
        }
    }

    /// Whether Python has a state for this thread.
    fn has_a_state_of_this_thread(&self) -> bool {
        // SAFETY: the interpreter runs, so the key of the thread states is there. The
        // call reads a value of this thread, and it needs no attached thread.
        !unsafe { ffi::PyGILState_GetThisThreadState() }.is_null()
    }
}

/// Whether this thread is one of the core that keeps its state.
fn keeps_its_state() -> bool {
    match STATE.get() {
        StateOfThread::NotKept => false,
        StateOfThread::Kept => true,
    }
}

/// A new `contextvars.Context`, in which each variable has its default.
pub(crate) fn new_context(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    static CONTEXT: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    CONTEXT.import(py, "contextvars", "Context")?.call0()
}

/// Calls `code`, code of the app, with `arguments` on this thread. On a thread of
/// the core it runs in a new context: a context variable that it sets ends with
/// the call.
///
/// Errors: what `code` raises.
pub(crate) fn call_app_code<'py>(
    code: &Bound<'py, PyAny>,
    arguments: Bound<'py, PyTuple>,
) -> PyResult<Bound<'py, PyAny>> {
    let py = code.py();
    if !keeps_its_state() {
        return code.call1(arguments);
    }
    let code_first = PyTuple::new(py, [code])?;
    let in_context = code_first
        .as_sequence()
        .concat(arguments.as_sequence())?
        .cast_into::<PyTuple>()?;
    new_context(py)?.call_method1(pyo3::intern!(py, "run"), in_context)
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::sync::mpsc::{channel, Sender};

    use perennial_core::process_runtime::{build_runtime, RuntimeShape};
    use perennial_core::thread_end::telling_its_end;
    use pyo3::types::PyDict;

    use super::*;

    /// The number of the thread state of this thread. CPython counts the states
    /// that it makes, so a new state has a new number.
    fn state_number(_py: Python<'_>) -> i64 {
        // SAFETY: the thread is attached, so it has a current state.
        unsafe { ffi::PyThreadState_GetID(ffi::PyThreadState_Get()) }
    }

    /// The names that `program` defines.
    fn names_of(program: &str) -> Py<PyDict> {
        Python::initialize();
        Python::attach(|py| {
            let names = PyDict::new(py);
            let program = CString::new(program).expect("the program has no zero byte");
            py.run(&program, Some(&names), None)
                .expect("the program runs");
            names.unbind()
        })
    }

    fn name<'py>(py: Python<'py>, names: &Py<PyDict>, name: &str) -> Bound<'py, PyAny> {
        let found = names.bind(py).get_item(name).expect("the names are a dict");
        found.expect("the program defines the name")
    }

    fn on_a_new_thread<T: Send>(body: impl FnOnce() -> T + Send) -> T {
        std::thread::scope(|scope| scope.spawn(body).join().expect("the thread ends"))
    }

    /// `work` on a thread that tells its end.
    fn on_a_thread_of_the_core<T: Send>(work: impl FnOnce() -> T + Send) -> T {
        on_a_new_thread(|| telling_its_end(work))
    }

    fn has_a_state() -> bool {
        let python = RunningInterpreter::now().expect("the interpreter runs");
        python.has_a_state_of_this_thread()
    }

    /// Attaches, and says at the end of the thread whether Python still has its state when
    /// the destructors of its thread-locals run.
    fn attach_and_watch_the_end(says: &Sender<bool>) {
        struct LooksInItsDestructor(Sender<bool>);
        impl Drop for LooksInItsDestructor {
            fn drop(&mut self) {
                let _receiver_is_there = self.0.send(has_a_state());
            }
        }
        thread_local! {
            static LOOKS: Cell<Option<LooksInItsDestructor>> = const { Cell::new(None) };
        }

        assert_eq!(attach(|_py| has_a_state()), Some(true));
        assert!(has_a_state(), "the thread keeps its state");
        LOOKS.set(Some(LooksInItsDestructor(says.clone())));
    }

    #[test]
    fn only_an_attach_that_keeps_its_state_leaves_one_on_a_thread_of_the_core() {
        Python::initialize();
        let seen = on_a_thread_of_the_core(|| {
            let before = has_a_state();
            let inside = attach_once(|_py| has_a_state());
            let after_one_call = has_a_state();
            let _ran = attach(|_py| ());
            [
                Some(before),
                inside,
                Some(after_one_call),
                Some(has_a_state()),
            ]
        });
        assert_eq!(seen, [false, true, false, true].map(Some));
    }

    /// Nobody would give the state back.
    #[test]
    fn a_thread_that_does_not_tell_its_end_keeps_no_state() {
        Python::initialize();
        let (inside, after) = on_a_new_thread(|| (attach(|_py| has_a_state()), has_a_state()));
        assert_eq!((inside, after), (Some(true), false));
    }

    /// In a destructor it can be too late: see the head of this file.
    #[test]
    fn a_thread_gives_its_state_back_before_the_destructors_of_its_thread_locals_run() {
        Python::initialize();
        let (says, said) = channel();
        on_a_thread_of_the_core(|| attach_and_watch_the_end(&says));
        assert_eq!(said.recv(), Ok(false));
    }

    #[test]
    fn a_worker_and_a_blocking_thread_of_a_runtime_give_their_states_back_before_they_end() {
        Python::initialize();
        let (says, said) = channel();
        let runtime = build_runtime(&RuntimeShape::producer()).expect("the runtime starts");
        let (of_the_worker, of_the_blocking) = (says.clone(), says);
        runtime.block_on(async {
            let worker = tokio::spawn(async move { attach_and_watch_the_end(&of_the_worker) });
            worker.await.expect("the worker attaches");
            let blocking =
                tokio::task::spawn_blocking(move || attach_and_watch_the_end(&of_the_blocking));
            blocking.await.expect("the blocking thread attaches");
        });
        drop(runtime);
        assert_eq!(said.iter().collect::<Vec<_>>(), [false, false]);
    }

    #[test]
    fn a_thread_of_the_core_makes_one_state_for_all_its_calls() {
        Python::initialize();
        let (kept, plain) = on_a_thread_of_the_core(|| {
            let plain = [(); 2].map(|()| Python::attach(state_number));
            ([(); 3].map(|()| attach(state_number)), plain)
        });
        assert_ne!(plain[0], plain[1], "a plain attach makes a state each time");
        assert!(kept[0].is_some());
        assert_eq!(kept, [kept[0]; 3]);
    }

    /// Python drops the values of the thread with its state.
    #[test]
    fn the_end_of_a_thread_gives_its_state_back() {
        let names = names_of(
            "import threading, weakref
class Value: pass
local = threading.local()
def keep():
    local.value = Value()
    return weakref.ref(local.value)
",
        );
        let (seen, is_alive) = on_a_thread_of_the_core(|| {
            let seen = attach(|py| name(py, &names, "keep").call0().expect("it keeps").unbind())
                .expect("the interpreter runs");
            let is_alive = attach(|py| !seen.call0(py).expect("a reference").is_none(py));
            (seen, is_alive)
        });
        assert_eq!(is_alive, Some(true), "the value stays between two calls");
        Python::attach(|py| {
            assert!(
                seen.call0(py).expect("a reference").is_none(py),
                "the thread has ended"
            );
        });
    }

    #[test]
    fn a_thread_of_python_keeps_its_own_state_and_its_context() {
        let names = names_of(
            "from contextvars import ContextVar
request = ContextVar('request', default='unset')
",
        );
        Python::attach(|py| {
            let own = state_number(py);
            let request = name(py, &names, "request");
            let _token = request
                .call_method1("set", ("of the caller",))
                .expect("it is set");
            assert_eq!(attach(state_number), Some(own));
            let seen = attach(|py| {
                let read = name(py, &names, "request")
                    .getattr("get")
                    .expect("the method");
                call_app_code(&read, PyTuple::empty(py))
                    .expect("it reads")
                    .extract::<String>()
            });
            assert_eq!(seen.expect("attached").expect("a text"), "of the caller");
            assert_eq!(state_number(py), own, "the thread is attached as before");
        });
    }

    #[test]
    fn code_of_the_app_keeps_a_thread_local_and_no_context_variable() {
        let names = names_of(
            "import threading
from contextvars import ContextVar
local = threading.local()
request = ContextVar('request', default='unset')
def body(number):
    before = (getattr(local, 'number', None), request.get())
    local.number = number
    request.set(f'of body {number}')
    return before
",
        );
        let seen = on_a_thread_of_the_core(|| {
            [1, 2].map(|number: i64| {
                attach(|py| {
                    let arguments = PyTuple::new(py, [number]).expect("a tuple");
                    call_app_code(&name(py, &names, "body"), arguments)
                        .and_then(|before| before.extract::<(Option<i64>, String)>())
                        .expect("the body runs")
                })
            })
        });
        assert_eq!(
            seen,
            [
                Some((None, "unset".to_owned())),
                Some((Some(1), "unset".to_owned())),
            ],
        );
    }
}
