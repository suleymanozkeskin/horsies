//! A held coroutine against the same coroutine alone.

use std::ffi::CStr;
use std::sync::Arc;

use perennial_core::host::HostLoop;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use uuid::Uuid;

use super::{LoopHolder, LoopOccupant, LoopWatch, HOLDER_OF_THE_STEP};

/// Whether this thread runs a step of a held coroutine now.
#[pyfunction]
fn is_held() -> bool {
    HOLDER_OF_THE_STEP.get().is_some()
}

/// Drives one coroutine in each way that `asyncio`, `await` and a library
/// have, alone and in the form that `hold` gives, and compares what the two
/// give. Its names `hold` and `is_held` come from the test.
const HELD_AGAINST_ALONE: &CStr = c"
import asyncio
import inspect
import types
import warnings
import weakref


async def body(log, held_steps):
    held_steps.append(is_held())
    try:
        log.append(await asyncio.sleep(0, 'slept'))
        held_steps.append(is_held())
        await asyncio.sleep(0)
        held_steps.append(is_held())
        return 'returned'
    except BaseException as reason:
        held_steps.append(is_held())
        log.append(repr(reason))
        raise


class Awaitable:
    def __init__(self, coroutine):
        self.coroutine = coroutine

    def __await__(self):
        return (yield from self.coroutine.__await__())


async def by_an_object(coroutine):
    return await Awaitable(coroutine)


async def by_a_coroutine(coroutine):
    return await coroutine


@types.coroutine
def generator(coroutine):
    return (yield from coroutine)


async def by_a_generator(coroutine):
    return await generator(coroutine)


def by_the_caller(coroutine):
    return coroutine


async def ended_as_a_task(coroutine):
    return await asyncio.create_task(coroutine)


async def cancelled_as_a_task(coroutine):
    task = asyncio.create_task(coroutine)
    await asyncio.sleep(0)
    task.cancel('stop now')
    await asyncio.wait([task])
    return task.cancelled()


async def ended_under_a_task_factory(coroutine):
    def factory(loop, given, **options):
        return asyncio.Task(by_a_coroutine(given), loop=loop, **options)

    asyncio.get_running_loop().set_task_factory(factory)
    return await asyncio.create_task(coroutine)


def ended_step_by_step(coroutine):
    given = [coroutine.send(None), coroutine.send(None)]
    try:
        coroutine.send(None)
    except StopIteration as end:
        return given, end.value


def ended_by_a_throw(*arguments):
    def drive(coroutine):
        coroutine.send(None)
        with warnings.catch_warnings():
            warnings.simplefilter('ignore', DeprecationWarning)
            try:
                coroutine.throw(*arguments)
            except LookupError as reason:
                return repr(reason)

    return drive


def closed(coroutine):
    coroutine.send(None)
    given = coroutine.close()
    try:
        coroutine.send(None)
    except RuntimeError as reason:
        return given, repr(reason)


DRIVEN = (by_the_caller, by_a_coroutine, by_an_object, by_a_generator)
ENDS = {
    'ended as a task': lambda coroutine: asyncio.run(ended_as_a_task(coroutine)),
    'cancelled as a task': lambda coroutine: asyncio.run(cancelled_as_a_task(coroutine)),
    'ended under a task factory': lambda coroutine: asyncio.run(ended_under_a_task_factory(coroutine)),
    'ended step by step': ended_step_by_step,
    'ended by a throw of one argument': ended_by_a_throw(LookupError('one')),
    'ended by a throw of three arguments': ended_by_a_throw(LookupError, LookupError('three'), None),
    'closed': closed,
}
for driven in DRIVEN:
    for name, end in ENDS.items():
        alone_log, alone_steps, held_log, held_steps = [], [], [], []
        alone = end(driven(body(alone_log, alone_steps)))
        held = end(driven(hold(body(held_log, held_steps))))
        subject = f'{name}, driven {driven.__name__}'
        assert (held, held_log) == (alone, alone_log), (subject, held, held_log, alone, alone_log)
        assert held_steps == [True] * len(alone_steps) and not is_held(), (subject, held_steps, alone_steps)


def what_a_library_reads(coroutine):
    coroutine.__name__, coroutine.__qualname__ = 'renamed', 'renamed.in_full'
    created = inspect.getcoroutinestate(coroutine)
    coroutine.send(None)
    read = {
        'states': [created, inspect.getcoroutinestate(coroutine)],
        'names': [coroutine.__name__, coroutine.__qualname__, coroutine.cr_code.co_name, coroutine.cr_frame.f_code.co_name],
        'awaits': type(coroutine.cr_await),
        'is a coroutine': [inspect.iscoroutine(coroutine), asyncio.iscoroutine(coroutine), inspect.isawaitable(coroutine)],
        'is a generator': [inspect.isgenerator(coroutine), hasattr(coroutine, 'gi_frame')],
        'has a weak reference': weakref.ref(coroutine)() is coroutine,
        'text': repr(coroutine).partition(' at ')[0],
    }
    coroutine.close()
    read['states'].append(inspect.getcoroutinestate(coroutine))
    return read


alone, held = what_a_library_reads(body([], [])), what_a_library_reads(hold(body([], [])))
assert held == alone, (held, alone)

coroutine = body([], [])
missing = [name for name in dir(coroutine) if not hasattr(hold(coroutine), name)]
coroutine.close()
assert not missing, missing
";

#[test]
fn a_held_coroutine_does_what_the_coroutine_does_alone_and_each_step_holds_the_loop() {
    Python::initialize();
    Python::attach(|py| -> PyResult<()> {
        let watch = LoopWatch::Watched(Arc::new(HostLoop::new()));
        let occupant = LoopOccupant::new(LoopHolder::WakeUp(Uuid::from_u128(1)), watch, None);
        let globals = PyDict::new(py);
        globals.set_item("hold", Bound::new(py, occupant)?.getattr("steps_of")?)?;
        globals.set_item("is_held", wrap_pyfunction!(is_held, py)?)?;
        py.run(HELD_AGAINST_ALONE, Some(&globals), None)
    })
    .expect("the held coroutine does what the coroutine does alone");
}

#[test]
fn held_coroutine_step_allocates_no_tuple_or_send_string() {
    Python::initialize();
    let extra_live: usize = Python::attach(|py| -> PyResult<usize> {
        let watch = LoopWatch::Watched(Arc::new(HostLoop::new()));
        let occupant = LoopOccupant::new(LoopHolder::WakeUp(Uuid::from_u128(2)), watch, None);
        let globals = PyDict::new(py);
        globals.set_item("hold", Bound::new(py, occupant)?.getattr("steps_of")?)?;
        py.run(
            c"
import tracemalloc
import types

live_samples = []

@types.coroutine
def sample_live(n):
    for _ in range(n):
        live_samples.append(tracemalloc.get_traced_memory()[0])
        yield None

async def runner(n):
    await sample_live(n)

# Warm up
c0 = hold(runner(3))
try:
    while True:
        c0.send(None)
except StopIteration:
    pass

# Measure the live bytes during a step; the bound `send` methods are made before the measure.
live_samples.clear()
bare = runner(5)
bare_send = bare.send
tracemalloc.start()
base_bare = tracemalloc.get_traced_memory()[0]
try:
    while True:
        bare_send(None)
except StopIteration:
    pass
bare_delta = live_samples[2] - base_bare
tracemalloc.stop()

live_samples.clear()
held = hold(runner(5))
held_send = held.send
tracemalloc.start()
base_held = tracemalloc.get_traced_memory()[0]
try:
    while True:
        held_send(None)
except StopIteration:
    pass
held_delta = live_samples[2] - base_held
tracemalloc.stop()

extra_live_bytes = max(0, held_delta - bare_delta)
",
            Some(&globals),
            None,
        )?;
        globals
            .get_item("extra_live_bytes")?
            .expect("extra_live_bytes")
            .extract()
    })
    .expect("run held coroutine step count");
    assert_eq!(
        extra_live, 0,
        "HeldCoroutine::send held {extra_live} extra live Python bytes on stack per step (PyTuple + un-interned 'send' PyString)"
    );
}

const BODY_NOTE_PROBE_ENV: &str = "PERENNIAL_TEST_PYTHON_BODY_NOTE_PROBE";
const BODY_NOTE_PROBE_TEST: &str = "loop_occupant::tests::body_note_probe";
/// The exit of the probe when its process noted a body.
const PROBE_BODY_NOTED: i32 = 10;
/// The exit of the probe when its process noted no body.
const PROBE_NO_BODY_NOTED: i32 = 11;

/// The body of the probe: a coroutine that returns at once.
const A_BODY: &CStr = c"
async def body():
    return 1
";

/// The body of the body note probe: in a process of its own, in which no body
/// began, the held coroutine of a body with the wait of its run takes one first
/// step of the case of the variable, then an exit whose code says whether the
/// process noted a body. Without the variable this test returns at once.
#[test]
fn body_note_probe() {
    use perennial_core::frame_protocol::{body_in_process, BodyInProcess};
    let Some(case) = std::env::var_os(BODY_NOTE_PROBE_ENV) else {
        return;
    };
    Python::initialize();
    Python::attach(|py| -> PyResult<()> {
        let globals = PyDict::new(py);
        py.run(A_BODY, Some(&globals), None)?;
        let coroutine = globals
            .get_item("body")?
            .expect("the probe defines its body")
            .call0()?;
        let watch = LoopWatch::Watched(Arc::new(HostLoop::new()));
        let occupant = LoopOccupant::new(LoopHolder::WakeUp(Uuid::from_u128(1)), watch, None);
        let wait = perennial_core::host::RunCancelSignal::default().waits_for_its_host();
        let held = occupant.steps_of_body(coroutine, Some(wait))?;
        // Each step ends the coroutine: a send with StopIteration, a throw with the
        // error that it throws in, a close with nothing.
        let _ended = match case.to_str() {
            Some("send") => held.call_method1("send", (py.None(),)),
            Some("throw") => {
                let error = py.get_type::<pyo3::exceptions::PyRuntimeError>();
                held.call_method1("throw", (error,))
            }
            Some("close") => held.call_method0("close"),
            other => panic!("unknown probe case {other:?}"),
        };
        Ok(())
    })
    .expect("the probe steps its body");
    std::process::exit(match body_in_process() {
        BodyInProcess::OneBegan => PROBE_BODY_NOTED,
        BodyInProcess::NoneBegan => PROBE_NO_BODY_NOTED,
    });
}

/// The exit code of the body note probe for `case`.
fn body_note_probe_exit(case: &str) -> Option<i32> {
    std::process::Command::new(std::env::current_exe().expect("the test binary"))
        .args([
            "--exact",
            BODY_NOTE_PROBE_TEST,
            "--nocapture",
            "--test-threads=1",
        ])
        .env(BODY_NOTE_PROBE_ENV, case)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .expect("the probe process runs")
        .code()
}

/// The loop of the host begins a body at the first send into its coroutine, and
/// that step notes the body in the child. A first throw or close (a task that
/// is cancelled before its first step) runs no line of the body and notes none.
/// Before, the core noted the body when it queued its start.
#[test]
fn a_held_body_is_noted_at_its_first_send_and_not_at_a_first_throw_or_close() {
    assert_eq!(body_note_probe_exit("send"), Some(PROBE_BODY_NOTED));
    assert_eq!(body_note_probe_exit("throw"), Some(PROBE_NO_BODY_NOTED));
    assert_eq!(body_note_probe_exit("close"), Some(PROBE_NO_BODY_NOTED));
}
