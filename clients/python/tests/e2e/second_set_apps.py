# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tasks, graphs and worker apps (`PERENNIAL_APP_LOCATOR` entry points) of the second-set live tests.

`DATABASE_URL` is the url of the worker. `DATABASE_URL_SESSION` is set only for the app that runs behind a transaction
pooler: it is the direct session url of the same database. `second_set_relay_app` also relays the outbox of the app
database at `PERENNIAL_APP_DATABASE_URL`, by a LISTEN on that url, or on `PERENNIAL_APP_DATABASE_SESSION_URL` when it is set.
"""

from __future__ import annotations

import pathlib
import threading
from datetime import timedelta
from typing import Any

import perennial
from tests.flow_support import FlowError, Num
from tests import environment


@perennial.task(
    'ss6_double',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=20),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
def double_task(attempt: perennial.Attempt, value: Num) -> perennial.TaskResult[int, FlowError]:
    _ = attempt
    return perennial.Ok(value.n * 2)


@perennial.graph(
    'ss6_double_graph',
    version=1,
    execution=perennial.Execution.ISOLATED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=10)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def double_graph(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', double_task, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


DEFINITIONS = perennial.Definitions(tasks=(double_task,), workflows=(double_graph,))


def database_of_the_worker() -> perennial.Database:
    session_url = environment.optional_variable('DATABASE_URL_SESSION')
    return perennial.Database(url=environment.required_variable('DATABASE_URL'), pooler_session_url=session_url)


def _build(app_databases: tuple[perennial.AppDatabase, ...] = ()) -> perennial.AsyncPerennial:
    worker = perennial.Worker(
        'ss6-worker',
        isolated=perennial.IsolatedProcesses(count=1),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    created = perennial.AsyncPerennial.create(
        DEFINITIONS, database=database_of_the_worker(), worker=worker, app_databases=app_databases
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def _listening_app_database() -> perennial.AppDatabase:
    """The app database whose relay listens: on its own url, or on the session url when one is set."""
    session_url = environment.optional_variable('PERENNIAL_APP_DATABASE_SESSION_URL')
    wake = (
        perennial.RelayWake.listen_on_database_url() if session_url is None
        else perennial.RelayWake.listen_on_session_url(session_url)
    )
    return perennial.AppDatabase('ss6_app', url=environment.required_variable('PERENNIAL_APP_DATABASE_URL'), relay_wake=wake)


def _append(path_text: str, line: str) -> None:
    with pathlib.Path(path_text).open('a', encoding='utf-8') as handle:
        handle.write(line + '\n')


def _build_with_notice_handlers() -> perennial.AsyncPerennial:
    """A worker with three `on_notice` handlers: one records the thread and the event, one raises on every event, and
    one records the events too. The files are named by `PERENNIAL_NOTICE_FIRST_FILE` and `PERENNIAL_NOTICE_LAST_FILE`."""
    app = _build()
    first_file = environment.required_variable('PERENNIAL_NOTICE_FIRST_FILE')
    last_file = environment.required_variable('PERENNIAL_NOTICE_LAST_FILE')

    def first(event: perennial.FeedEvent) -> None:
        thread = threading.current_thread()
        _append(first_file, f'{type(event).__name__}|{thread.name}|{thread is threading.main_thread()}')

    def failing(event: perennial.FeedEvent) -> None:
        raise RuntimeError(f'the handler failed on {type(event).__name__}')

    def last(event: perennial.FeedEvent) -> None:
        _append(last_file, type(event).__name__)

    for handler in (first, failing, last):
        app.ops.on_notice(handler)
    return app


def __getattr__(name: str) -> Any:
    match name:
        case 'second_set_worker_app':
            return _build()
        case 'second_set_notice_app':
            return _build_with_notice_handlers()
        case 'second_set_relay_app':
            return _build((_listening_app_database(),))
        case _:
            raise AttributeError(name)
