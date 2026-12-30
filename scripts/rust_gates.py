"""The parts of a Rust file that stand behind a gate of test code, read from the source with no build.

There are two gates. `cfg(test)`: only the test build of the own crate has the item. `cfg(any(test, feature = "test-support"))`: a
build with the feature has it too, and that is how the tests of another crate see it. Two lists read this module: the constants of
crossclient/list_rust_constants.py and the checks of .github/scripts/test_core_layout.py.
"""

from __future__ import annotations

import re
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Final

sys.path.insert(0, str(Path(__file__).resolve().parent))

from move_core_module import Token, lex  # noqa: E402  # the folder of the module is no package

# The words of an attribute without spaces. A test build with a further condition is test code; `any(test, <a target>)` is product
# code of that target.
_TEST: Final[re.Pattern[str]] = re.compile(r'#\[cfg\((?:test|all\(test,.*\))\)\]')
_TEST_SUPPORT: Final[str] = '#[cfg(any(test,feature="test-support"))]'
_CLOSING: Final[dict[str, str]] = {'(': ')', '[': ']', '{': '}'}
_ITEM_WORDS: Final[frozenset[str]] = frozenset(
    {'async', 'const', 'enum', 'extern', 'fn', 'impl', 'macro_rules', 'mod', 'pub', 'static', 'struct', 'trait', 'type', 'unsafe', 'use'}
)


class Gate(Enum):
    TEST = 'cfg(test)'
    TEST_SUPPORT = 'cfg(any(test, feature = "test-support"))'


class Form(Enum):
    ITEM = 'a function, a type, a module or another item: a user of it does not compile without it'
    PART = 'a statement, a field or an arm: without it the code around it compiles and does less'


@dataclass(frozen=True, slots=True)
class GatedPlace:
    """One gated place: from its first attribute to its end, as places in the source."""

    gate: Gate
    form: Form
    start: int
    end: int
    # For `mod name;`: the name, or the text of the `path` attribute. For every other place None.
    module_file: str | None


def _group_end(tokens: Sequence[Token], at: int) -> int:
    """The index after the group that opens at `at`."""
    waiting: list[str] = []
    for index in range(at, len(tokens)):
        text = tokens[index].text
        if text in _CLOSING:
            waiting.append(_CLOSING[text])
        elif waiting and text == waiting[-1]:
            waiting.pop()
            if not waiting:
                return index + 1
    return len(tokens)


def _place_end(tokens: Sequence[Token], at: int, form: Form) -> int:
    """The index after the item, the statement, the field or the arm that begins at `at`."""
    ends_at_a_comma = form is Form.PART and tokens[at].text != 'let'
    while at < len(tokens):
        match tokens[at].text:
            case ';':
                return at + 1
            case ',' if ends_at_a_comma:
                return at + 1
            case '}' | ')' | ']':
                return at
            case '{':
                at = _group_end(tokens, at)
                # `Name { field } => ...` and `let Name { field } = ...` go on after the braces.
                if at >= len(tokens) or not tokens[at].text.startswith('='):
                    return at
            case '(' | '[':
                at = _group_end(tokens, at)
            case _:
                at += 1
    return at


def _gate_of(attribute: str) -> Gate | None:
    if attribute == _TEST_SUPPORT:
        return Gate.TEST_SUPPORT
    return Gate.TEST if _TEST.fullmatch(attribute) else None


def gated_places(source: str) -> list[GatedPlace]:
    """Each gated place of `source`, in its order. A place inside of another one is in the list too."""
    if 'cfg(' not in source:
        return []
    tokens = lex(source).tokens
    found: list[GatedPlace] = []
    at = 0
    while at + 1 < len(tokens):
        if tokens[at].text != '#' or tokens[at + 1].text != '[':
            at += 1
            continue
        first, path = at, None
        gates: set[Gate] = set()
        while at + 1 < len(tokens) and tokens[at].text == '#' and tokens[at + 1].text == '[':
            end = _group_end(tokens, at + 1)
            words = [token.text for token in tokens[at:end]]
            gate = _gate_of(''.join(words))
            if gate is not None:
                gates.add(gate)
            if words[2:4] == ['path', '=']:
                path = words[4].strip('"')
            at = end
        if not gates or at >= len(tokens):
            continue
        form = Form.ITEM if tokens[at].text in _ITEM_WORDS else Form.PART
        end = _place_end(tokens, at, form)
        words = [token.text for token in tokens[at:end]]
        module = (path or words[-2]) if words[-1:] == [';'] and 'mod' in words[:-2] else None
        # The narrower gate decides when a place has both.
        gate = Gate.TEST if Gate.TEST in gates else Gate.TEST_SUPPORT
        found.append(GatedPlace(gate, form, tokens[first].start, tokens[end - 1].end, module))
    return found


def gate_at(places: Sequence[GatedPlace], at: int) -> Gate | None:
    """The narrowest gate over the place `at` of the source that `places` belong to."""
    over = {place.gate for place in places if place.start <= at < place.end}
    return Gate.TEST if Gate.TEST in over else next(iter(over), None)


def without_places(source: str, places: Sequence[GatedPlace]) -> str:
    """`source` with a space for each character of `places`. The lines stay."""
    for place in places:
        source = source[: place.start] + re.sub(r'[^\n]', ' ', source[place.start : place.end]) + source[place.end :]
    return source
