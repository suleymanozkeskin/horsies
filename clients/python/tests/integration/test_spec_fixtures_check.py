"""`perennial.check` on the frozen v10 fixtures: the intentional definition defects and the one finding, by code."""

from __future__ import annotations

import importlib
import sys

import perennial

from tests.spec_paths import SPEC_ROOT

_SPEC_PY_TESTS_DIR = str(SPEC_ROOT / 'tests' / 'python')


def test_check_finds_the_two_intentional_defects_and_the_unread_stop_request_of_the_spec_fixtures() -> None:
    """Found, and nothing else: a graph placeholder used in `len()`, an end hook whose input type does not fit, and a body
    that never reads the stop request that its task leaves to it."""
    sys.dont_write_bytecode = True
    if _SPEC_PY_TESTS_DIR not in sys.path:
        sys.path.insert(0, _SPEC_PY_TESTS_DIR)
    fixtures = importlib.import_module('fixtures')
    checked = perennial.check(fixtures.DEFINITIONS)
    assert isinstance(checked, perennial.Err)
    assert isinstance(checked.error, perennial.InvalidConfig)
    codes = {problem.code for problem in checked.error.problems}
    assert codes == {
        perennial.CheckProblemCode.NODE_VALUE_USED_OUTSIDE_INPUT,
        perennial.CheckProblemCode.END_HOOK_INPUT_TYPE_MISMATCH,
        perennial.CheckProblemCode.STOP_REQUEST_NOT_READ,
    }
