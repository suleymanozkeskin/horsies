"""A user's own program that serves a scenario app with `app.serve()` (catalog dimension `entry`).

Usage: python [interpreter options] serve_entry.py async|blocking <module:attribute>

`async` awaits `AsyncPerennial.serve()` of the attribute; `blocking` calls `Perennial.serve()` of the attribute. Each child
process of the worker re-runs this exact command line and serves as a child when it reaches `serve()`, so this program
does nothing before `serve()` that a child must not do twice.
Exit codes: 0 the worker stopped; 1 serve() answered a refusal; 2 a usage error.
"""

from __future__ import annotations

import asyncio
import importlib
import sys

import perennial


def load(locator: str) -> perennial.AsyncPerennial | perennial.Perennial:
    module_name, _, attribute = locator.partition(':')
    module = importlib.import_module(module_name)
    value: object = getattr(module, attribute)  # kein-slop: ignore[no-dynamic-getattr] -- the locator names the module and the attribute of the user app to serve
    assert isinstance(value, (perennial.AsyncPerennial, perennial.Perennial)), f'{locator} is not an app'
    return value


def main(argv: list[str]) -> int:
    if len(argv) != 3 or argv[1] not in ('async', 'blocking'):
        print('usage: serve_entry.py async|blocking <module:attribute>', file=sys.stderr)
        return 2
    app = load(argv[2])
    match argv[1]:
        case 'async':
            assert isinstance(app, perennial.AsyncPerennial), app
            outcome = asyncio.run(app.serve())
        case _:
            assert isinstance(app, perennial.Perennial), app
            outcome = app.serve()
    print(f'serve() answered {outcome}', flush=True)
    return 0 if type(outcome).__name__ == 'Ok' else 1


if __name__ == '__main__':
    sys.exit(main(sys.argv))
