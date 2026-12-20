"""The signature of a failing case: what a shrunk case must keep failing with (design 5).

A signature is the invariant that broke, the kind of its subject and the engine code, if there is one. Paths, node ids and
numbers are left out of the subject, so a smaller case that breaks the same invariant on another run has the same
signature. A smaller case that breaks another invariant, or another engine code, has another signature: the shrinker never
slides from one bug to another.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Final, cast

from tests.e2e.generated.checks import CheckReport, Finding, InvariantName

RUN_PATH: Final = re.compile(r'\br(?:\.[A-Za-z0-9_]+)*\b')
"""A run path or a work path of a case: the root run is `r` (generate.py)."""
NUMBER: Final = re.compile(r'\d+')
ENGINE_CODE: Final = re.compile(r'\b[A-Z][a-z0-9]+(?:[A-Z][a-z0-9]+)+\b')
"""An engine code in the text of a read defect: CamelCase, such as `HistoryReadContract`."""
PATH_WORD: Final = 'PATH'
NUMBER_WORD: Final = 'N'


@dataclass(frozen=True, slots=True)
class Signature:
    """`subject_kind` is the subject text with run paths and numbers replaced. `engine_code` is the code of a read defect
    (`engine_clean` only): no other invariant carries one. `difference` is where the observed end differs from the expected
    one, as a path of keys without list positions (`model_end` only): two ends that differ in another place are another
    finding."""

    invariant: InvariantName
    subject_kind: str
    engine_code: str | None
    difference: str | None

    def text(self) -> str:
        code = '' if self.engine_code is None else f' [{self.engine_code}]'
        where = '' if self.difference is None else f' differing at {self.difference}'
        return f'{self.invariant} on {self.subject_kind}{code}{where}'


def subject_kind_of(subject: str) -> str:
    """The subject without run paths and numbers."""
    return NUMBER.sub(NUMBER_WORD, RUN_PATH.sub(PATH_WORD, subject))


def engine_code_of(finding: Finding) -> str | None:
    """The last CamelCase word of the defect text of an `engine_clean` finding. `None` for every other invariant, and for a
    defect text without such a word."""
    match finding.invariant:
        case 'engine_clean':
            found = ENGINE_CODE.findall(str(finding.observed))
            return found[-1] if found else None
        case _:
            return None


def difference_path(expected: object, observed: object) -> str:  # SAFETY: the values are JSON data of any type from two observations; the function checks their types before it reads them
    """The keys, joined by `/`, down to the first place where two JSON values differ; a list is entered as `[]` at its first
    differing member. The empty text when the values differ at the top (a different kind or scalar)."""
    if isinstance(expected, dict) and isinstance(observed, dict):
        expected_keys, observed_keys = cast('dict[str, object]', expected), cast('dict[str, object]', observed)  # SAFETY: the values are JSON data of any type from two observations; the function checks their types before it reads them
        for key in sorted(set(expected_keys) | set(observed_keys)):
            if key not in expected_keys or key not in observed_keys:
                return f'/{key}'
            if expected_keys[key] != observed_keys[key]:
                return f'/{key}' + difference_path(expected_keys[key], observed_keys[key])
        return ''
    if isinstance(expected, list) and isinstance(observed, list):
        expected_items, observed_items = cast('list[object]', expected), cast('list[object]', observed)  # SAFETY: the values are JSON data of any type from two observations; the function checks their types before it reads them
        for first, second in zip(expected_items, observed_items, strict=False):
            if first != second:
                return '[]' + difference_path(first, second)
        return '[]'
    return ''


def difference_of(finding: Finding) -> str | None:
    """Where the observed value differs from the expected one, for `model_end`; `None` for every other invariant."""
    match finding.invariant:
        case 'model_end':
            return difference_path(finding.expected, finding.observed)
        case _:
            return None


def signature_of(finding: Finding) -> Signature:
    return Signature(finding.invariant, subject_kind_of(finding.subject), engine_code_of(finding), difference_of(finding))


def signatures_of(report: CheckReport) -> tuple[Signature, ...]:
    """The distinct signatures of the findings of a report, in report order."""
    return tuple(dict.fromkeys(signature_of(f) for f in report.findings))
