# clients/python/examples/acme/scenarios/__main__.py
"""Scenario dispatch. Run from `clients/python`:

    uv run python -m examples.acme.scenarios <name>

Each scenario except `seed` needs the database that a worker has set up.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from typing import Final

from ..app import app
from . import (
    bulk_import,
    chaos,
    decide_returns,
    flash_sale,
    maintenance,
    pause_disabled,
    problem_child,
    rush,
    seed,
    steady,
)

SCENARIOS: Final[dict[str, Callable[[], int]]] = {
    'seed': seed.run,
    'pause-disabled': pause_disabled.run,
    'steady': steady.run,
    'rush': rush.run,
    'problem-child': problem_child.run,
    'decide-returns': decide_returns.run,
    'bulk-import': bulk_import.run,
    'flash-sale': flash_sale.run,
    'chaos': chaos.run,
    'maintenance': maintenance.run,
}


def main() -> int:
    """Parse the scenario name and run it. Returns a process exit code."""
    parser = argparse.ArgumentParser(
        prog='python -m examples.acme.scenarios',
        description='Acme Clothing demo scenarios.',
    )
    parser.add_argument(
        'scenario',
        choices=sorted(SCENARIOS),
        help='which scenario to run',
    )
    arguments = parser.parse_args()
    with app:
        return SCENARIOS[arguments.scenario]()


if __name__ == '__main__':
    raise SystemExit(main())
