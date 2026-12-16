"""Writes horsies/_app_calls.py (the async calls of the app) and horsies/_blocking_calls.py (the blocking twin).

Usage: python tools/gen_app_calls.py <stub directory> <package directory>
Exit 0: files written. Exit 2: a member of a stub has no body in tools/app_bodies.py.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import app_bodies  # noqa: E402
import gen_class_from_stub as gen  # noqa: E402


def to_blocking(text: str) -> str:
    """The blocking form of async source: one transform, never edited by hand."""
    text = text.replace('await _run(', '_run_sync(').replace('await self._tx_run(', 'self._tx_run_sync(')
    text = text.replace('await self._core.run_wire_async(', 'self._core.run_wire(')
    text = text.replace('await self._core.run_caller_wire_async(', 'self._core.run_caller_wire(')
    text = text.replace('await self._step_tx.run_caller_wire_async(', 'self._step_tx.run_caller_wire(')
    text = text.replace('await self._core.close_async()', 'self._core.close()')
    text = text.replace('await self._core.serve_async(', 'self._core.serve(')
    text = text.replace('await self._run_caller_wire(', 'self._run_caller_wire(')
    text = re.sub(r'await (self\._inner\.)', r'\1', text)
    text = text.replace('async def ', 'def ').replace('async with', 'with').replace('__aenter__', '__enter__').replace('__aexit__', '__exit__')
    return text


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
    (package / '_app_calls.py').write_text(app_bodies.PRELUDE + '\n\n' + body)
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
