//! The starts on a real asyncio loop.

use std::ffi::CStr;

use pyo3::prelude::*;
use pyo3::types::PyDict;

use super::{BodyStart, BodyStarts, StartEnd};

/// A start that calls a Python function, which says whether it started a body.
struct CalledStart {
    function: Py<PyAny>,
}

impl BodyStart for CalledStart {
    fn start(&self, py: Python<'_>) -> StartEnd {
        let started = self
            .function
            .call0(py)
            .and_then(|answer| answer.extract::<bool>(py))
            .expect("the function of a test answers a bool");
        match started {
            true => StartEnd::Started,
            false => StartEnd::NotStarted,
        }
    }
}

#[pyclass(frozen)]
struct Starts {
    starts: BodyStarts,
}

#[pymethods]
impl Starts {
    #[new]
    fn new() -> Self {
        Self {
            starts: BodyStarts::default(),
        }
    }

    fn add(&self, event_loop: &Bound<'_, PyAny>, function: Py<PyAny>) -> PyResult<()> {
        self.starts
            .add(event_loop, Box::new(CalledStart { function }))
    }
}

/// Runs `code`, which has the class `Starts`.
fn run(code: &CStr) {
    Python::initialize();
    Python::attach(|py| -> PyResult<()> {
        let names = PyDict::new(py);
        names.set_item("Starts", py.get_type::<Starts>())?;
        py.run(code, Some(&names), None)
    })
    .expect("each assertion of the code holds");
}

#[test]
fn a_start_that_comes_alone_runs_at_once() {
    run(c"
import asyncio

async def main():
    starts, seen, loop = Starts(), [], asyncio.get_running_loop()
    for number in range(3):
        starts.add(loop, lambda: seen.append(number) or True)
        assert seen == list(range(number + 1)), seen
        await asyncio.sleep(0)
        await asyncio.sleep(0)

asyncio.run(main())
");
}

#[test]
fn starts_that_come_together_get_one_turn_each_in_their_order() {
    run(c"
import asyncio

async def main():
    starts, seen, loop, in_the_turn = Starts(), [], asyncio.get_running_loop(), 0

    def a_later_turn():
        nonlocal in_the_turn
        in_the_turn = 0

    def start(number):
        nonlocal in_the_turn
        in_the_turn += 1
        assert in_the_turn == 1, (number, seen)
        loop.call_soon(a_later_turn)
        seen.append(number)
        return True

    for number in range(50):
        starts.add(loop, lambda number=number: start(number))
    assert seen == [0], seen
    for _ in range(200):
        await asyncio.sleep(0)
    assert seen == list(range(50)), seen

asyncio.run(main())
");
}

#[test]
fn a_start_that_starts_nothing_gives_its_turn_to_the_next_one() {
    run(c"
import asyncio

async def main():
    starts, seen, loop, turn = Starts(), [], asyncio.get_running_loop(), 0
    for name, started in (('a', False), ('b', True), ('c', False), ('d', False), ('e', True), ('f', True)):
        starts.add(loop, lambda name=name, started=started: seen.append((name, turn)) or started)
    for turn in range(1, 10):
        await asyncio.sleep(0)
    turns = dict(seen)
    assert [name for name, _ in seen] == list('abcdef'), seen
    assert turns['a'] == turns['b'] == 0, seen
    assert turns['b'] < turns['c'] == turns['d'] == turns['e'] < turns['f'], seen

asyncio.run(main())
");
}

#[test]
fn a_closed_loop_drops_the_starts_that_wait_and_another_loop_starts_at_once() {
    run(c"
import asyncio
import gc
import weakref

class Start:
    def __init__(self, seen):
        self.seen = seen

    def __call__(self):
        self.seen.append('ran')
        return True

starts, seen = Starts(), []
first = asyncio.new_event_loop()
starts.add(first, Start(seen))
waits = Start(seen)
gone = weakref.ref(waits)
starts.add(first, waits)
del waits
assert seen == ['ran'] and gone() is not None, seen
second = asyncio.new_event_loop()
starts.add(second, Start(seen))
assert seen == ['ran', 'ran'], seen
first.close()
gc.collect()
assert gone() is None
second.close()
");
}
