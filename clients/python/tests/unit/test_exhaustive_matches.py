"""A `match` on a closed type names every member or ends with `case _: assert_never(...)`.

Pyright (strict, `reportMatchNotExhaustive`) refuses a `match` with no catch-all arm that misses a member. This test
covers the catch-all arm: an arm that takes everything (`case _:` or a bare name) must end the match with
`assert_never(...)` or with a `raise`. An arm that passes or returns a value gives a new member of the type the
same answer as the old ones, and nothing fails when the type grows.

A `raise` arm is the crash for a subject that is not a closed type (a text, a dictionary of the core, an unknown
class of the host). A subject that is a closed type uses `assert_never`, which pyright checks.
"""

from __future__ import annotations

import ast

from source_scan_support import library_source_files, relative_name

type Key = tuple[str, str, str]

ALLOWED: dict[Key, str] = {
    ('core/client_checks/client_only.py', 'value', 'return value'): (
        'The subject is an expression of the Python `ast`: the set of nodes is the language grammar. The arm gives every '
        'expression that is no awaited call and no `.passed_up()` back as it is, and the scan reads it.'
    ),
    ('core/client_checks/durable_scan.py', 'node', 'pass'): (
        'The subject is a node of the Python `ast`: the set of nodes is the language grammar, and the arm skips the nodes '
        'that the scan does not read.'
    ),
    ('core/client_checks/durable_scan.py', 'name', "detail = f'the name of a wait member is no written text: {written_call(node, name)}'"): (
        'The subject is the expression in the place of a name, a node of the Python `ast`: every form but a written text is '
        'the problem `WAIT_MEMBER_NAME_NOT_LITERAL`.'
    ),
    ('core/client_checks/durable_scan.py', 'name', 'pass'): (
        'The subject is the expression in the place of a name, a node of the Python `ast`: only a written text can repeat a '
        'name, and the call itself refuses a repeated name of another form.'
    ),
    ('core/client_checks/graph_scan.py', 'node', 'pass'): (
        'The subject is a node of the Python `ast`: the set of nodes is the language grammar, and the arm skips the nodes '
        'that the scan does not read.'
    ),
    ('core/client_checks/stop_request_scan.py', 'node', 'pass'): (
        'The subject is a node of the Python `ast`: the set of nodes is the language grammar, and the arm skips the nodes '
        'that the scan does not read.'
    ),
    ('core/client_checks/wait_member_scan.py', 'node', 'pass'): (
        'The subject is a node of the Python `ast`: the set of nodes is the language grammar, and the arm skips the nodes '
        'that the scan does not read.'
    ),
    ('core/client_checks/names.py', 'node', 'pass'): (
        'The subject is a node of the Python `ast`: the set of nodes is the language grammar, and the arm skips the nodes '
        'that the scan does not read.'
    ),
    ('_context_calls.py', 'raw_cause', "try:\n    cause = StopCause(raw_cause)\nexcept ValueError as err:\n    raise PerennialDefect('attempt.stop_request', f'the core named the stop cause {raw_cause!r}') from err"): (
        'The subject is a text of the core. The arm turns it into a `StopCause` and raises a defect for a text that names no '
        'member.'
    ),
    ('core/codec.py', 'kind', 'return _NOT_HANDLED'): (
        'The subject is the `kind` member of a user dictionary that may be a graph outcome of the core. A dictionary of any '
        'other kind is a user value: the arm answers "not a graph outcome" and the caller reads it as a value.'
    ),
    ('core/pydantic_rules.py', 'problem', "return f'Input should follow the rule {rule} of pydantic'"): (
        'The subject is a problem of pydantic: another version can have more rules. The arm names a rule that this client does '
        'not know, and leaves out its text, which can hold a part of the refused input.'
    ),
    ('core/refusals.py', 'cls_name', 'return _decode_payload_refusal_part2(cls_name, payload, subject, detail)'): (
        'The subject is the class name text of a core refusal. The match is split in two functions for its length; the second '
        'raises `WireDecodeError` for a name that no arm holds.'
    ),
    ('core/refusals.py', 'cls_name', 'simple = _NO_PAYLOAD_CLASSES.get(cls_name)'): (
        'The subject is the class name text of a core refusal. The arm looks the name up in the table of refusals with no '
        'payload and hands every other name to `_decode_payload_refusal`, which raises `WireDecodeError` for an unknown name.'
    ),
    ('core/worker/__init__.py', 'answer', 'return NoCreateResult(type(answer).__name__)'): (
        'The subject is what a function of the user returned, a value of any type. The arm refuses every value that is no '
        'result of `create`, and names its type.'
    ),
    ('core/worker/rerun_entry.py', 'entry', 'if not os.path.exists(path):\n    return NotRerunnableEntry(EntryNotRerunnable.SCRIPT_PATH_NOT_FOUND, path)'): (
        'The subject is the first word of the command line of the worker, a text. After the named words (`""`, `-c`, `-`, '
        '`-m`) every other text is a script path: the arm checks that the path exists.'
    ),
    ('core/zone_key.py', 'zone', 'return None'): (
        'The subject is a value of any type that the caller gives as a time zone. `None` is the answer "this value has no IANA '
        'name", and the caller refuses it (`str | None` is the declared result).'
    ),
}


def _is_assert_never(statement: ast.stmt) -> bool:
    match statement:
        case ast.Expr(value=ast.Call(func=ast.Name(id='assert_never') | ast.Attribute(attr='assert_never'))):
            return True
        case _:
            return False


def catch_all_arms_that_hide_a_member(source: str) -> list[tuple[str, str]]:
    """For each `match` of `source`: the subject and the first statement of each catch-all arm that neither calls
    `assert_never` nor raises."""
    found: list[tuple[str, str]] = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Match):
            continue
        for arm in node.cases:
            takes_everything = isinstance(arm.pattern, ast.MatchAs) and arm.pattern.pattern is None and arm.guard is None
            if not takes_everything:
                continue
            ends_loudly = any(_is_assert_never(statement) or isinstance(statement, ast.Raise) for statement in arm.body)
            if not ends_loudly:
                found.append((ast.unparse(node.subject), ast.unparse(arm.body[0])))
    return found


def _found_in_library() -> set[Key]:
    found: set[Key] = set()
    for path in library_source_files():
        if path.suffix != '.py':
            continue
        for subject, first in catch_all_arms_that_hide_a_member(path.read_text(encoding='utf-8')):
            found.add((relative_name(path), subject, first))
    return found


def test_no_catch_all_arm_hides_a_member_beyond_the_allowed_ones() -> None:
    unlisted = sorted(_found_in_library() - set(ALLOWED))
    assert not unlisted, 'a `case _` that neither calls assert_never nor raises:\n' + '\n'.join(map(str, unlisted))


def test_every_allowed_arm_is_still_in_the_code() -> None:
    stale = sorted(set(ALLOWED) - _found_in_library())
    assert not stale, 'allowed arms that no longer exist (remove them):\n' + '\n'.join(map(str, stale))


def test_the_scan_finds_a_catch_all_arm_that_returns_a_value() -> None:
    wrong = 'def f(x: int | str) -> str:\n    match x:\n        case int():\n            return "a"\n        case _:\n            return "b"\n'
    assert catch_all_arms_that_hide_a_member(wrong) == [('x', "return 'b'")]


def test_the_scan_finds_a_catch_all_arm_that_passes() -> None:
    wrong = 'def f(x: int | str) -> None:\n    match x:\n        case int():\n            pass\n        case other:\n            pass\n'
    assert catch_all_arms_that_hide_a_member(wrong) == [('x', 'pass')]


def test_the_scan_passes_assert_never_a_raise_and_a_match_that_names_every_member() -> None:
    right = (
        'from typing import assert_never\n'
        'def f(x: int | str) -> str:\n    match x:\n        case int():\n            return "a"\n        case _:\n            assert_never(x)\n'
        'def g(x: str) -> str:\n    match x:\n        case "a":\n            return "a"\n        case _:\n            raise ValueError(x)\n'
        'def h(x: int | str) -> str:\n    match x:\n        case int():\n            return "a"\n        case str():\n            return "b"\n'
    )
    assert catch_all_arms_that_hide_a_member(right) == []
