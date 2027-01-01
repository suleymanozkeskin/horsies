//! The registry against the list that asyncio gives of its tasks.

use std::ffi::CStr;
use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::{PyCFunction, PyDict, PyTuple};
use uuid::Uuid;

use super::KnownTasks;
use crate::loop_occupant::{mark_context, LoopHolder, LoopOccupant, LoopWatch};

fn occupant(py: Python<'_>, number: u128) -> Bound<'_, LoopOccupant> {
    let holder = LoopHolder::Run(Uuid::from_u128(number));
    let occupant = LoopOccupant::new(holder, LoopWatch::NotWatched, None);
    Bound::new(py, occupant).expect("an occupant")
}

fn names_of<'py>(py: Python<'py>, program: &CStr) -> Bound<'py, PyDict> {
    let names = PyDict::new(py);
    py.run(program, Some(&names), None)
        .expect("the program runs");
    names
}

/// asyncio as the registry reads it, with sets of its own: the tasks of the tests
/// beside are not in them. It counts how often it is asked for its tasks.
const OWN_ASYNCIO: &CStr = c"
import asyncio
import contextvars
import types
import weakref


class TaskOfALibrary:
    def __init__(self, loop):
        self.loop = loop

    def get_loop(self):
        return self.loop

    def done(self):
        return False


TASK_OF_A_LIBRARY = TaskOfALibrary(None)


class OwnAsyncio:
    Task = asyncio.Task

    def __init__(self, **tasks):
        self.made = weakref.WeakSet()
        self.tasks = types.SimpleNamespace(**{'_scheduled_tasks': self.made, '_eager_tasks': set(), **tasks})
        self.times_asked = 0

    def without(self, name):
        delattr(self.tasks, name)
        return self

    def all_tasks(self, loop):
        self.times_asked += 1
        made = {*self.made, *(getattr(self.tasks, '_eager_tasks', None) or ())}
        return {task for task in made if task.get_loop() is loop and not task.done()}

    def task(self, loop, context, seconds):
        task = asyncio.Task(asyncio.sleep(seconds), loop=loop, context=context)
        self.made.add(task)
        return task

    def begins(self, task):
        self.made.remove(task)
        self.tasks._eager_tasks.add(task)


def stop(loop, tasks):
    for task in tasks:
        task.cancel()
    loop.run_until_complete(asyncio.wait(tasks))
    loop.close()
";

/// How long a task of these tests waits: until the test stops it, or not at all.
const UNTIL_THE_STOP: f64 = 3600.0;
const NOT_AT_ALL: f64 = 0.0;

#[derive(Clone, Copy, Debug)]
enum Made {
    /// The task factory tells the registry.
    ByTheFactory,
    /// `asyncio.Task(...)` tells nobody.
    ByHand,
}

struct World<'py> {
    names: Bound<'py, PyDict>,
    asyncio: Bound<'py, PyAny>,
    known: Arc<KnownTasks>,
}

impl<'py> World<'py> {
    /// `asyncio`: the expression that makes the asyncio of the test.
    fn new(py: Python<'py>, asyncio: &CStr) -> Self {
        let names = names_of(py, OWN_ASYNCIO);
        let asyncio = py
            .eval(asyncio, Some(&names), None)
            .expect("an asyncio of the test");
        let known = KnownTasks::of(&asyncio).expect("a registry");
        Self {
            names,
            asyncio,
            known,
        }
    }

    fn call(&self, program: &CStr) -> Bound<'py, PyAny> {
        let py = self.names.py();
        py.eval(program, Some(&self.names), None)
            .expect("the call gives a value")
    }

    fn event_loop(&self) -> Bound<'py, PyAny> {
        self.call(c"asyncio.new_event_loop()")
    }

    fn task(
        &self,
        event_loop: &Bound<'py, PyAny>,
        of: &Bound<'py, LoopOccupant>,
        made: Made,
        seconds: f64,
    ) -> Bound<'py, PyAny> {
        let context = self.call(c"contextvars.Context()");
        mark_context(&context, of).expect("the context takes the mark");
        let task = self
            .asyncio
            .call_method1("task", (event_loop, context, seconds))
            .expect("a task");
        match made {
            Made::ByTheFactory => self.known.know(&task).expect("the registry takes it"),
            Made::ByHand => {}
        }
        task
    }

    /// The tasks that the registry gives for `of`, in the order of their addresses.
    fn live(
        &self,
        event_loop: &Bound<'py, PyAny>,
        of: &Bound<'py, LoopOccupant>,
    ) -> Vec<*mut pyo3::ffi::PyObject> {
        let found = self
            .known
            .live_tasks(event_loop, |occupant| std::ptr::eq(occupant, of.get()))
            .expect("the registry answers");
        addresses(&found)
    }

    fn times_asked(&self) -> usize {
        let count = self.asyncio.getattr("times_asked").expect("the count");
        count.extract().expect("a number")
    }

    fn stop(&self, event_loop: &Bound<'py, PyAny>, tasks: Vec<Bound<'py, PyAny>>) {
        let stop = self.call(c"stop");
        let _none = stop.call1((event_loop, tasks)).expect("the tasks end");
    }
}

fn addresses(tasks: &[Bound<'_, PyAny>]) -> Vec<*mut pyo3::ffi::PyObject> {
    let mut addresses: Vec<_> = tasks.iter().map(Bound::as_ptr).collect();
    addresses.sort_unstable();
    addresses
}

#[test]
fn a_run_finds_its_tasks_and_asks_asyncio_only_after_one_made_by_hand() {
    Python::initialize();
    Python::attach(|py| {
        let world = World::new(py, c"OwnAsyncio()");
        let event_loop = world.event_loop();
        let (run, neighbour) = (occupant(py, 1), occupant(py, 2));
        let mut all: Vec<_> = (0..50)
            .map(|_| world.task(&event_loop, &neighbour, Made::ByTheFactory, UNTIL_THE_STOP))
            .collect();
        let of_the_factory = world.task(&event_loop, &run, Made::ByTheFactory, UNTIL_THE_STOP);
        for _ in 0..3 {
            let found = world.live(&event_loop, &run);
            assert_eq!(found, [of_the_factory.as_ptr()]);
        }
        assert_eq!(world.times_asked(), 0);

        let by_hand = world.task(&event_loop, &run, Made::ByHand, UNTIL_THE_STOP);
        let of_the_run = [of_the_factory, by_hand];
        for _ in 0..3 {
            assert_eq!(world.live(&event_loop, &run), addresses(&of_the_run));
            assert_eq!(world.live(&event_loop, &neighbour), addresses(&all));
        }
        assert_eq!(world.times_asked(), 1, "the registry learned the task");
        all.extend(of_the_run);
        world.stop(&event_loop, all);
    });
}

/// Another asyncio, or a library that changed it: no error, and no task is missed.
#[test]
fn an_asyncio_without_its_sets_is_asked_each_time() {
    Python::initialize();
    let changed = [
        c"OwnAsyncio().without('_scheduled_tasks')",
        c"OwnAsyncio().without('_eager_tasks')",
        c"OwnAsyncio(_scheduled_tasks=types.SimpleNamespace(data=[]))",
        c"OwnAsyncio(_eager_tasks=None)",
        // A set that asyncio does not fill, and one that has only the tasks of libraries.
        c"OwnAsyncio(_scheduled_tasks=weakref.WeakSet())",
        c"OwnAsyncio(_scheduled_tasks=weakref.WeakSet({TASK_OF_A_LIBRARY}))",
    ];
    for asyncio in changed {
        // First with a registry that knows no task, then with one that knows a task.
        for first in [Made::ByHand, Made::ByTheFactory] {
            Python::attach(|py| {
                let world = World::new(py, asyncio);
                let event_loop = world.event_loop();
                let run = occupant(py, 1);
                let of_the_run = [first, Made::ByHand]
                    .map(|made| world.task(&event_loop, &run, made, UNTIL_THE_STOP));
                for times in 1..=3 {
                    let found = world.live(&event_loop, &run);
                    assert_eq!(found, addresses(&of_the_run), "{asyncio:?} {first:?}");
                    assert_eq!(world.times_asked(), times, "{asyncio:?} {first:?}");
                }
                world.stop(&event_loop, of_the_run.into());
            });
        }
    }
}

#[test]
fn a_task_of_a_library_that_has_no_context_is_of_no_run() {
    Python::initialize();
    Python::attach(|py| {
        let world = World::new(py, c"OwnAsyncio()");
        let event_loop = world.event_loop();
        let run = occupant(py, 1);
        let of_a_library = world
            .call(c"TaskOfALibrary")
            .call1((&event_loop,))
            .expect("a task of a library");
        let made = world.asyncio.getattr("made").expect("the set");
        let _none = made.call_method1("add", (&of_a_library,)).expect("added");
        let by_hand = world.task(&event_loop, &run, Made::ByHand, UNTIL_THE_STOP);
        for _ in 0..3 {
            assert_eq!(world.live(&event_loop, &run), [by_hand.as_ptr()]);
        }
        assert_eq!(world.times_asked(), 1, "the registry learned both");
        world.stop(&event_loop, vec![by_hand]);
    });
}

/// A body can end inside the first step of a task when a library runs the loop from
/// inside that step.
#[test]
fn a_run_finds_a_task_made_by_hand_that_runs_its_first_step() {
    Python::initialize();
    Python::attach(|py| {
        let world = World::new(py, c"OwnAsyncio()");
        let event_loop = world.event_loop();
        let run = occupant(py, 1);
        let waits = world.task(&event_loop, &run, Made::ByTheFactory, UNTIL_THE_STOP);
        assert_eq!(world.live(&event_loop, &run), [waits.as_ptr()]);
        let begins = world.task(&event_loop, &run, Made::ByHand, UNTIL_THE_STOP);
        let _none = world
            .asyncio
            .call_method1("begins", (&begins,))
            .expect("the task is in its first step");
        let of_the_run = [waits, begins];
        assert_eq!(world.live(&event_loop, &run), addresses(&of_the_run));
        world.stop(&event_loop, of_the_run.into());
    });
}

/// asyncio has them too, so they count: a task made by hand costs one question, also
/// when it has ended and something still holds it.
#[test]
fn an_ended_task_and_a_task_of_another_loop_are_not_given() {
    Python::initialize();
    for (made, questions) in [(Made::ByTheFactory, 0), (Made::ByHand, 1)] {
        Python::attach(|py| {
            let world = World::new(py, c"OwnAsyncio()");
            let (event_loop, other_loop) = (world.event_loop(), world.event_loop());
            let run = occupant(py, 1);
            let ended = world.task(&event_loop, &run, made, NOT_AT_ALL);
            let _none = event_loop
                .call_method1("run_until_complete", (&ended,))
                .expect("the task ends");
            let elsewhere = world.task(&other_loop, &run, made, UNTIL_THE_STOP);
            let alive = world.task(&event_loop, &run, Made::ByTheFactory, UNTIL_THE_STOP);
            for _ in 0..3 {
                assert_eq!(world.live(&event_loop, &run), [alive.as_ptr()], "{made:?}");
                assert_eq!(world.live(&other_loop, &run), [elsewhere.as_ptr()]);
            }
            assert_eq!(world.times_asked(), questions, "{made:?}");
            world.stop(&event_loop, vec![alive]);
            world.stop(&other_loop, vec![elsewhere]);
        });
    }
}

#[test]
fn the_registry_forgets_a_task_that_leaves_the_memory() {
    Python::initialize();
    Python::attach(|py| {
        let world = World::new(py, c"OwnAsyncio()");
        let event_loop = world.event_loop();
        let run = occupant(py, 1);
        let of_the_factory = world.task(&event_loop, &run, Made::ByTheFactory, UNTIL_THE_STOP);
        let by_hand = world.task(&event_loop, &run, Made::ByHand, UNTIL_THE_STOP);
        assert_eq!(world.live(&event_loop, &run).len(), 2);
        assert_eq!(world.known.lock().tasks.len(), 2);
        world.stop(&event_loop, vec![of_the_factory, by_hand]);
        let collect = py.import("gc").expect("gc").getattr("collect");
        let _freed = collect.expect("its function").call0().expect("it runs");
        assert_eq!(world.known.lock().tasks.len(), 0);
    });
}

/// Programs of random tasks: made by a task factory, by hand, eager ones, ones of a
/// subclass, with children, timers, cancels and cycles of references. After each turn
/// the registry gives for each run what the list of asyncio gives.
const RANDOM_PROGRAMS: &CStr = c"
import asyncio
import contextvars
import gc
import random


class Subclass(asyncio.Task):
    pass


class Cycle:
    pass


FACTORIES = (
    lambda loop, coroutine, **options: asyncio.Task(coroutine, loop=loop, **options),
    lambda loop, coroutine, **options: asyncio.Task(coroutine, loop=loop, eager_start=True, **options),
    lambda loop, coroutine, **options: Subclass(coroutine, loop=loop, **options),
)
BY_HAND = (
    lambda loop, coroutine: asyncio.Task(coroutine, loop=loop),
    lambda loop, coroutine: asyncio.Task(coroutine, loop=loop, eager_start=True),
    lambda loop, coroutine: Subclass(coroutine, loop=loop),
)


async def work(choose, depth=0):
    kind = choose.randrange(6)
    if kind == 1:
        await asyncio.sleep(choose.random() * 0.002)
    elif kind == 2:
        try:
            async with asyncio.timeout(0.0005):
                await asyncio.sleep(1)
        except TimeoutError:
            pass
    elif kind == 3 and depth < 3:
        await asyncio.gather(*(work(choose, depth + 1) for _ in range(choose.randrange(4))))
    elif kind == 4:
        cycle = Cycle()
        cycle.parts = [cycle, asyncio.current_task()]
        await asyncio.sleep(0.0002)
    elif kind == 5:
        await asyncio.sleep(0)


def start(loop, choose, kept):
    how = choose.randrange(8)
    if how < len(BY_HAND):
        task = BY_HAND[how](loop, work(choose))
    elif how == len(BY_HAND):
        loop.call_later(0.0003, lambda: loop.create_task(work(choose)))
        return
    else:
        task = loop.create_task(work(choose))
    if choose.random() < 0.5:
        kept.append(task)
    if choose.random() < 0.1:
        task.cancel()


async def program(seed, turns):
    choose = random.Random(seed)
    loop = asyncio.get_running_loop()

    def factory(loop, coroutine, **options):
        task = FACTORIES[seed % len(FACTORIES)](loop, coroutine, **options)
        know(task)
        return task

    loop.set_task_factory(factory)
    kept = []
    for turn in range(turns):
        for _ in range(choose.randrange(5)):
            choose.choice(contexts).run(start, loop, choose, kept)
        if kept and choose.random() < 0.3:
            kept.pop(choose.randrange(len(kept)))
        if choose.random() < 0.02:
            gc.collect()
        for occupant in occupants:
            listed = {task for task in asyncio.all_tasks(loop) if loop_occupant(task.get_context()) is occupant}
            given = live(loop, occupant)
            assert len(given) == len(set(given)) and set(given) == listed, (seed, turn, given, listed)
            del listed, given
        await asyncio.sleep(0)


for seed in range(9):
    asyncio.run(program(seed, turns=150))
";

#[test]
fn random_programs_give_the_tasks_that_asyncio_lists() {
    Python::initialize();
    Python::attach(|py| {
        let asyncio = py.import("asyncio").expect("asyncio");
        let known = KnownTasks::of(asyncio.as_any()).expect("a registry");
        let knows = Arc::clone(&known);
        let know = PyCFunction::new_closure(
            py,
            None,
            None,
            move |arguments: &Bound<'_, PyTuple>, _options: Option<&Bound<'_, PyDict>>| {
                knows.know(&arguments.get_item(0)?)
            },
        );
        let live = PyCFunction::new_closure(
            py,
            None,
            None,
            move |arguments: &Bound<'_, PyTuple>,
                  _options: Option<&Bound<'_, PyDict>>|
                  -> PyResult<Vec<Py<PyAny>>> {
                let of = arguments.get_item(1)?.cast_into::<LoopOccupant>()?;
                let found = known.live_tasks(&arguments.get_item(0)?, |occupant| {
                    std::ptr::eq(occupant, of.get())
                })?;
                Ok(found.into_iter().map(Bound::unbind).collect())
            },
        );
        let occupants = [1, 2].map(|number| occupant(py, number));
        let new_context = || {
            let contextvars = py.import("contextvars").expect("contextvars");
            contextvars.call_method0("Context").expect("a context")
        };
        // The code of both runs, and code of nobody.
        let contexts = [new_context(), new_context(), new_context()];
        for (context, occupant) in contexts.iter().zip(&occupants) {
            mark_context(context, occupant).expect("the context takes the mark");
        }
        let names = PyDict::new(py);
        let loop_occupant = wrap_pyfunction!(crate::loop_occupant::loop_occupant, py);
        for (name, value) in [
            ("know", know.expect("a function").into_any()),
            ("live", live.expect("a function").into_any()),
            (
                "loop_occupant",
                loop_occupant.expect("a function").into_any(),
            ),
            ("occupants", occupants.into_pyobject(py).expect("a list")),
            ("contexts", contexts.into_pyobject(py).expect("a list")),
        ] {
            names.set_item(name, value).expect("the program takes it");
        }
        if let Err(difference) = py.run(RANDOM_PROGRAMS, Some(&names), None) {
            difference.print(py);
            panic!("the registry and the list of asyncio differ");
        }
    });
}
