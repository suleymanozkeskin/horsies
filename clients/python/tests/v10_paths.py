"""Repository-relative locator for the frozen `api/v10` specification directory.

`roadmap/durable-execution/redesign/api/v10` is not tracked inside the git repository; it lives
beside the main checkout (4 levels up from `clients/python/tests`) or beside a worktree under
`artifacts/wt-*` (6 levels up). This matches the lookup in TypeScript's
`tests/integration/v10_programs.test.ts`.
"""

from __future__ import annotations

import pathlib

_TESTS_DIR = pathlib.Path(__file__).resolve().parent
_CANDIDATES: tuple[pathlib.Path, ...] = (
    (_TESTS_DIR / '../../../../../roadmap/durable-execution/redesign/api/v10').resolve(),
    (_TESTS_DIR / '../../../roadmap/durable-execution/redesign/api/v10').resolve(),
)


def find_v10_root() -> pathlib.Path:
    for candidate in _CANDIDATES:
        if candidate.is_dir():
            return candidate
    checked = ', '.join(str(path) for path in _CANDIDATES)
    raise FileNotFoundError(f'could not locate frozen api/v10 spec; checked: {checked}')


V10_ROOT: pathlib.Path = _CANDIDATES[0] if _CANDIDATES[0].is_dir() else _CANDIDATES[1]
