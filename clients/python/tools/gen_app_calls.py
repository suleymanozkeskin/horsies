"""Writes perennial/_app_calls.py (the async calls of the app) and perennial/_blocking_calls.py (the blocking twin).

Usage: python tools/gen_app_calls.py <stub directory> <package directory>
Exit 0: files written. Exit 2: a member of a stub has no body in tools/app_bodies.py.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import doc_texts  # noqa: E402
import app_bodies  # noqa: E402
import gen_class_from_stub as gen  # noqa: E402


ASYNC_TO_BLOCKING_NAMES = {
    'AsyncPerennial': 'Perennial',
    'AsyncNoWaitApp': 'NoWaitApp',
    'AsyncCallsNow': 'CallsNow',
    'AsyncCallsAfterCommit': 'CallsAfterCommit',
    'AsyncCallerTransaction': 'CallerTransaction',
    'AsyncOutboxCallsAfterCommit': 'OutboxCallsAfterCommit',
    'AsyncOutboxTransaction': 'OutboxTransaction',
    'AsyncSchedules': 'Schedules',
    'AsyncQueues': 'Queues',
    'AsyncTasks': 'Tasks',
    'AsyncLimits': 'Limits',
    'AsyncFeed': 'Feed',
    'AsyncOps': 'Ops',
    'AsyncDbConnection': 'DbConnection',
    'AsyncStepConnection': 'StepConnection',
}


def to_blocking(text: str) -> str:
    """The blocking form of async source: one transform, never edited by hand."""
    text = text.replace('await _run_send(', '_run_send_sync(').replace('await _run_start(', '_run_start_sync(')
    text = text.replace('await _run(', '_run_sync(').replace('await self._calls.run(', 'self._calls.run(')
    text = text.replace('await self._core.run_wire_async(', 'self._core.run_wire_blocking(')
    text = text.replace('async def ', 'def ')
    text = text.replace('from perennial._app_calls import', 'from perennial._blocking_calls import')
    for old, new in ASYNC_TO_BLOCKING_NAMES.items():
        text = re.sub(rf'\b{old}\b', new, text)
    return text


def blocking_tables() -> tuple[dict[tuple[str, str], str], dict[str, str]]:
    bodies: dict[tuple[str, str], str] = {}
    for (async_class, member), text in app_bodies.APP_BODIES.items():
        blocking_class = ASYNC_TO_BLOCKING_NAMES.get(async_class)
        if blocking_class is None:
            continue
        name = {'__aenter__': '__enter__', '__aexit__': '__exit__'}.get(member, member)
        bodies[(blocking_class, name)] = to_blocking(text)
    bodies.update(app_bodies.BLOCKING_BODIES)
    return bodies, app_bodies.BLOCKING_EXTRAS


def to_blocking_prelude() -> str:
    return app_bodies.BLOCKING_PRELUDE


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        print(__doc__)
        return 2
    stubs, package = Path(argv[1]), Path(argv[2])
    try:
        body = gen.render_classes(stubs / '_app.pyi', app_bodies.ASYNC_CLASSES, app_bodies.APP_BODIES, app_bodies.APP_EXTRAS)
    except gen.MissingBody as missing:
        print(f'gen_app_calls: no body for {missing}', file=sys.stderr)
        return 2
    (package / '_app_calls.py').write_text(app_bodies.PRELUDE + '\n\n' + app_bodies.ASYNC_TRANSACTION_CALLS + '\n\n' + body + '\n' + app_bodies.ASYNC_EPILOGUE)
    blocking_bodies, blocking_extras = blocking_tables()
    try:
        blocking = gen.render_classes(stubs / '_blocking.pyi', app_bodies.BLOCKING_CLASSES, blocking_bodies, blocking_extras)
    except gen.MissingBody as missing:
        print(f'gen_app_calls: no blocking body for {missing}', file=sys.stderr)
        return 2
    (package / '_blocking_calls.py').write_text(to_blocking_prelude() + '\n\n' + app_bodies.BLOCKING_TRANSACTION_CALLS + '\n\n' + blocking + '\n' + app_bodies.BLOCKING_EPILOGUE)
    for name in ('_app_calls.py', '_blocking_calls.py'):
        doc_texts.apply_texts(package / name, stubs)
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
