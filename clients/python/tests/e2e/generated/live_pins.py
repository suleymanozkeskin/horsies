"""The pinned live sample, read from its one definition in `test_live.py` (LIVE_SEEDS).

The TypeScript live runner and the Rust live harness read the pins through this module, so the three clients run the
same pinned cases without copies. `read_pinned_seeds` is pure: it reads one source text and returns the pairs in the
order of the assignment.
"""

from __future__ import annotations

import ast
import pathlib
from typing import Final, cast, get_args

from tests.e2e.generated.case import Mode

TEST_LIVE_PATH: Final = pathlib.Path(__file__).parent / 'test_live.py'
LIVE_SEEDS_NAME: Final = 'LIVE_SEEDS'


class LivePinsError(Exception):
    """The live pin assignment is missing or is not a table of modes to seed lists: names the file and cause."""

    def __init__(self, subject: str, cause: str) -> None:
        super().__init__(f'{subject}: {cause}')
        self.subject = subject
        self.cause = cause


def read_pinned_seeds(path: pathlib.Path = TEST_LIVE_PATH) -> tuple[tuple[Mode, int], ...]:
    """The pinned `(mode, seed)` pairs of `LIVE_SEEDS` in the source text, in insertion order. Raises `LivePinsError`."""
    try:
        source = path.read_text(encoding='utf-8')
    except OSError as failure:
        raise LivePinsError(path.name, f'cannot be read: {failure}') from failure
    try:
        tree = ast.parse(source, filename=str(path))
    except SyntaxError as failure:
        raise LivePinsError(path.name, f'is not Python source: {failure}') from failure
    value: object = None
    found = False
    for node in tree.body:
        match node:
            case ast.AnnAssign(target=ast.Name(id=name), value=value_node) if name == LIVE_SEEDS_NAME and value_node is not None:
                found, value = True, value_node
            case ast.Assign(targets=targets, value=value_node) if any(isinstance(t, ast.Name) and t.id == LIVE_SEEDS_NAME for t in targets):
                found, value = True, value_node
            case _:
                continue
    if not found or value is None:
        raise LivePinsError(path.name, f'has no {LIVE_SEEDS_NAME} assignment')
    try:
        decoded = ast.literal_eval(value)
    except (ValueError, TypeError) as failure:
        raise LivePinsError(path.name, f'{LIVE_SEEDS_NAME} is not a literal table: {failure}') from failure
    if not isinstance(decoded, dict):
        raise LivePinsError(path.name, f'{LIVE_SEEDS_NAME} must be a table of modes to seed tuples')
    modes = get_args(Mode)
    pins: list[tuple[Mode, int]] = []
    for raw_mode, raw_seeds in cast('dict[object, object]', decoded).items():  # SAFETY: the literal table is JSON-like data; each key and value is checked here
        if not isinstance(raw_mode, str) or raw_mode not in modes:
            raise LivePinsError(path.name, f'{LIVE_SEEDS_NAME} names an unknown mode {raw_mode!r}')
        if not isinstance(raw_seeds, (tuple, list)):
            raise LivePinsError(path.name, f'{LIVE_SEEDS_NAME}[{raw_mode!r}] is not a list of seeds')
        for raw_seed in cast('list[object]', raw_seeds):  # SAFETY: the value was checked to be a list; each member is checked here
            if not isinstance(raw_seed, int) or isinstance(raw_seed, bool) or raw_seed < 0:
                raise LivePinsError(path.name, f'{LIVE_SEEDS_NAME}[{raw_mode!r}] holds a seed that is not a whole number: {raw_seed!r}')
            pins.append((cast('Mode', raw_mode), raw_seed))  # SAFETY: raw_mode was checked to be one of the Mode literals
    return tuple(pins)
