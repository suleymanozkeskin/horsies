"""`horsies.check` on the frozen v10 fixtures: the intentional definition defects are found, by code."""

from __future__ import annotations

import importlib
import sys

import horsies

from tests.spec_paths import SPEC_ROOT

_SPEC_PY_TESTS_DIR = str(SPEC_ROOT / 'tests' / 'python')


def test_check_finds_the_two_intentional_defects_of_the_spec_fixtures() -> None:
    """A graph placeholder used in `len()` and an end hook whose input type does not fit are found, and nothing else."""
    sys.dont_write_bytecode = True
    if _SPEC_PY_TESTS_DIR not in sys.path:
        sys.path.insert(0, _SPEC_PY_TESTS_DIR)
    fixtures = importlib.import_module('fixtures')
    checked = horsies.check(fixtures.DEFINITIONS)
    assert isinstance(checked, horsies.Err)
    assert isinstance(checked.error, horsies.InvalidConfig)
    codes = {problem.code for problem in checked.error.problems}
    assert codes == {
        horsies.CheckProblemCode.NODE_VALUE_USED_OUTSIDE_INPUT,
        horsies.CheckProblemCode.END_HOOK_INPUT_TYPE_MISMATCH,
    }
