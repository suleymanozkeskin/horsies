"""No stub in library code: a marker of unfinished work in a hand-written file of the package fails this test.

Generated files (`_catalog/`) are left out: the generator writes them, and its own tests guard its output.
Test files are left out: they are not in the package.

Each allowed marker names the file, the marker and the count, with the reason. The count must match exactly, so a
removed marker fails this test until its entry is removed too.
"""

from __future__ import annotations

import re
from collections import Counter

from source_scan_support import library_source_files, relative_name

# One regular expression per marker. All match without regard to case.
MARKERS: dict[str, re.Pattern[str]] = {
    'NotImplementedError': re.compile(r'NotImplementedError', re.IGNORECASE),
    'NotImplemented': re.compile(r'\bNotImplemented\b'),
    'TODO': re.compile(r'\bTODO\b', re.IGNORECASE),
    'FIXME': re.compile(r'\bFIXME\b', re.IGNORECASE),
    'not implemented': re.compile(r'not[ _-]+(?:yet[ _-]+)?implemented', re.IGNORECASE),
    'unimplemented': re.compile(r'unimplemented', re.IGNORECASE),
    'waits for the core': re.compile(r'waits? for the core', re.IGNORECASE),
}

# (file, marker) -> (count of lines, reason).
ALLOWED: dict[tuple[str, str], tuple[int, str]] = {
    ('_app_calls.py', 'NotImplementedError'): (
        2,
        'A catch of the error that `loop.add_signal_handler` and `remove_signal_handler` raise on a platform that has no '
        'signal handlers in its event loop. It is no stub.',
    ),
    ('_outcome_support.py', 'NotImplemented'): (
        1,
        'The value that `__eq__` returns for an operand of another class (Python data model). It is no stub.',
    ),
    ('_testing.py', 'waits for the core'): (
        1,
        'OPEN, listed for the lead: `lose_reply_until_give_up` raises a defect until the test runtime of the core has an '
        'arming that loses every reply of a call until `give_up_after`.',
    ),
    ('core/lost_calls.py', 'waits for the core'): (
        2,
        'OPEN, listed for the lead: a lost call read back from its text has no run ids until the core has a function of '
        'the text form that gives them.',
    ),
    ('core/wire_sends.py', 'waits for the core'): (
        1,
        'OPEN, listed for the lead: the answer of a held call carries no pre-assigned run id until the core has per-verb '
        'held answers.',
    ),
}


def markers_in(text: str) -> Counter[str]:
    """The count of lines of `text` for each marker that the lines hold."""
    found: Counter[str] = Counter()
    for line in text.splitlines():
        for marker, pattern in MARKERS.items():
            if pattern.search(line):
                found[marker] += 1
    return found


def _found_markers() -> Counter[tuple[str, str]]:
    found: Counter[tuple[str, str]] = Counter()
    for path in library_source_files():
        for marker, count in markers_in(path.read_text(encoding='utf-8')).items():
            found[(relative_name(path), marker)] += count
    return found


def test_the_library_has_no_marker_of_unfinished_work_beyond_the_allowed_ones() -> None:
    found = _found_markers()
    allowed_counts = Counter({key: count for key, (count, _reason) in ALLOWED.items()})
    unlisted = {key: count for key, count in (found - allowed_counts).items()}
    assert not unlisted, f'a marker of unfinished work in library code: {unlisted}'


def test_every_allowed_marker_is_still_in_the_library_with_the_same_count() -> None:
    found = _found_markers()
    stale = {key: (count, found[key]) for key, (count, _reason) in ALLOWED.items() if found[key] != count}
    assert not stale, f'allowed markers that changed (allowed count, found count): {stale}'


def test_every_allowed_marker_has_a_reason() -> None:
    assert all(len(reason) > 20 for _count, reason in ALLOWED.values())


def test_the_scan_finds_a_marker_in_one_wrong_line() -> None:
    assert markers_in('def f() -> int:\n    raise NotImplementedError\n') == Counter({'NotImplementedError': 1})
    assert markers_in('x = 1  # todo: later\n') == Counter({'TODO': 1})
    assert markers_in('"""The send is not implemented."""\n') == Counter({'not implemented': 1})
    assert markers_in('def f() -> int:\n    return 1\n') == Counter()


def test_the_scan_leaves_out_generated_files() -> None:
    names = {relative_name(path) for path in library_source_files()}
    assert 'core/codec.py' in names
    assert not any(name.startswith('_catalog/') for name in names)
