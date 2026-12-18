"""A user's own program that serves a scenario app with `app.serve()` (catalog dimension `entry`).

Usage: python [interpreter options] serve_entry.py async|blocking <module:attribute>

`async` awaits `AsyncHorsies.serve()` of the attribute; `blocking` calls `Horsies.serve()` of the attribute. Each child
process of the worker re-runs this exact command line and serves as a child when it reaches `serve()`, so this program
does nothing before `serve()` that a child must not do twice.
Exit codes: 0 the worker stopped; 1 serve() answered a refusal; 2 a usage error.
"""

from __future__ import annotations

import asyncio
import importlib
import sys
from typing import Any


def load(locator: str) -> Any:
    module_name, _, attribute = locator.partition(':')
    return getattr(importlib.import_module(module_name), attribute)


def main(argv: list[str]) -> int:
    if len(argv) != 3 or argv[1] not in ('async', 'blocking'):
        print('usage: serve_entry.py async|blocking <module:attribute>', file=sys.stderr)
        return 2
    app = load(argv[2])
    match argv[1]:
        case 'async':
            outcome = asyncio.run(app.serve())
        case _:
            outcome = app.serve()
    print(f'serve() answered {outcome}', flush=True)
    return 0 if type(outcome).__name__ == 'Ok' else 1


if __name__ == '__main__':
    sys.exit(main(sys.argv))
