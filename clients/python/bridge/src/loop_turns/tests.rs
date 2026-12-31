//! The turns of a real asyncio loop.

use std::collections::VecDeque;
use std::ffi::CStr;
use std::time::{Duration, Instant};

use pyo3::prelude::*;
use pyo3::types::PyDict;

use super::{turns_of, LoopStep, Pieces, TurnUse};

/// A start that calls a Python function, which says whether it started a body.
struct CalledStart {
    function: Py<PyAny>,
}

impl LoopStep for CalledStart {
    fn run(&self, py: Python<'_>) -> TurnUse {
        let started = self
            .function
            .call0(py)
            .and_then(|answer| answer.extract::<bool>(py))
            .expect("the function of a test answers a bool");
        match started {
            true => TurnUse::Taken,
            false => TurnUse::NotTaken,
        }
    }
}

/// The turns of the loop that each call names.
#[pyclass(frozen)]
struct Starts;

#[pymethods]
impl Starts {
    #[new]
    fn new() -> Self {
        Self
    }

    fn add(&self, event_loop: &Bound<'_, PyAny>, function: Py<PyAny>) -> PyResult<()> {
        turns_of(event_loop)?.add(event_loop, Box::new(CalledStart { function }))
    }

    fn later<'py>(&self, event_loop: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
        turns_of(event_loop)?.later(event_loop, None)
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

/// The first piece is due at once. The next one waits while bodies wait, and has its
/// turn when no body does.
#[test]
fn a_piece_goes_after_the_bodies_that_wait_and_the_work_goes_in_its_order() {
    run(c"
import asyncio

async def work(starts, loop, name, seen):
    for number in range(3):
        await starts.later(loop)
        seen.append(f'{name}{number}')

async def main():
    starts, seen, loop = Starts(), [], asyncio.get_running_loop()
    works = [asyncio.create_task(work(starts, loop, name, seen)) for name in 'xy']
    await asyncio.sleep(0)
    for number in range(5):
        starts.add(loop, lambda number=number: seen.append(number) or True)
    await asyncio.gather(*works)
    bodies = [name for name in seen if isinstance(name, int)]
    pieces = [name for name in seen if isinstance(name, str)]
    assert bodies == [0, 1, 2, 3, 4], seen
    assert pieces == ['x0', 'y0', 'x1', 'y1', 'x2', 'y2'], seen
    assert seen.index(4) < seen.index('x1'), seen

asyncio.run(main())
");
}

/// Bodies come without end: each one waits again as soon as it went on. Ten pieces
/// end before the bodies had one round, and a piece at the end of the queue would
/// wait for a round each time.
#[test]
fn the_work_ends_while_a_thousand_bodies_wait_all_the_time() {
    run(c"
import asyncio, time

PIECES, BODIES = 10, 1_000

async def main():
    starts, loop, ended, ran = Starts(), asyncio.get_running_loop(), False, 0
    def body():
        nonlocal ran
        ran += 1
        until = time.perf_counter() + 0.001
        while time.perf_counter() < until:
            pass
        if not ended:
            loop.call_soon(starts.add, loop, body)
        return True
    for _ in range(BODIES):
        starts.add(loop, body)
    for _ in range(PIECES):
        await starts.later(loop)
    ended = True
    assert ran < BODIES, ran

asyncio.run(main())
");
}

/// The rule of the time, on a clock of the test: one piece in each 20 ms, and one
/// count of progress in each 250 ms.
#[test]
fn a_piece_is_due_each_20_ms_and_its_progress_each_250_ms() {
    Python::initialize();
    Python::attach(|py| {
        let begun = Instant::now();
        let at = |millis: u64| begun + Duration::from_millis(millis);
        let mut pieces = Pieces {
            waiting: VecDeque::new(),
            last_at: None,
            progress_shown_at: begun,
        };
        assert!(pieces.is_due(begun), "the first piece is due at once");
        pieces.last_at = Some(at(5));
        assert!(!pieces.is_due(at(24)));
        assert!(pieces.is_due(at(25)));

        let _none_waits = pieces.progress_due(py, at(249));
        assert_eq!(pieces.progress_shown_at, begun);
        let _none_waits = pieces.progress_due(py, at(250));
        assert_eq!(pieces.progress_shown_at, at(250));
    });
}

#[test]
fn work_in_pieces_that_is_alone_gets_the_next_turn() {
    run(c"
import asyncio

async def main():
    starts, loop = Starts(), asyncio.get_running_loop()
    for _ in range(20):
        turn = starts.later(loop)
        assert not turn.done(), 'the loop has not turned'
        await asyncio.sleep(0)
        assert turn.done()

asyncio.run(main())
");
}

/// Work that its run cancelled leaves its turn to the work behind it.
#[test]
fn cancelled_work_takes_no_turn() {
    run(c"
import asyncio

async def main():
    starts, loop = Starts(), asyncio.get_running_loop()
    first, second = starts.later(loop), starts.later(loop)
    first.cancel()
    await asyncio.sleep(0)
    assert second.done()

asyncio.run(main())
");
}

/// The list goes away with the loop, also when work waits in it.
#[test]
fn a_loop_that_closes_while_work_waits_is_freed() {
    run(c"
import asyncio, gc, weakref

starts, loop = Starts(), asyncio.new_event_loop()
turn = starts.later(loop)
gone = weakref.ref(loop)
loop.close()
del loop, turn
gc.collect()
assert gone() is None
");
}

#[test]
fn two_loops_that_are_used_in_turn_keep_the_order_of_their_own_starts() {
    run(c"
import asyncio

starts, first, second, seen = Starts(), asyncio.new_event_loop(), asyncio.new_event_loop(), []
for name in 'abc':
    starts.add(first, lambda name=name: seen.append(name) or True)
starts.add(second, lambda: seen.append('x') or True)
starts.add(first, lambda: seen.append('d') or True)
starts.add(second, lambda: seen.append('y') or True)
assert seen == ['a', 'x'], seen
def one_turn(loop):
    loop.call_soon(loop.stop)
    loop.run_forever()

for number in range(3):
    one_turn(first)
    assert len([name for name in seen if name in 'abcd']) == number + 2, seen
one_turn(second)
assert [name for name in seen if name in 'abcd'] == ['a', 'b', 'c', 'd'], seen
assert [name for name in seen if name in 'xy'] == ['x', 'y'], seen
first.close()
second.close()
");
}
