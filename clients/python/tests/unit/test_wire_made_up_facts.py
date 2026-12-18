"""No made-up fact at the wire boundary: the modules that decode answers of the core hold no literal in place of a value.

`x or ''`, `d.get(key, 0)`, `getattr(o, name, [])`, `'' if x is None else x`, a constructor keyword `limit=''` and the nil
UUID are refused in the decoder modules. A fact that the core always gives is a defect when it is missing
(`HorsiesDefect`); a fact that may be absent has its own variant.

A site that stays is in `ALLOWED` with its reason. A reason that starts with `OPEN:` is a site that is not settled: the
spec has no form for the absent fact, or the fix is not in this package. The lead decides each of them. A stale entry
fails the test, so the list only shrinks.
"""

from __future__ import annotations

from collections import Counter

from made_up_fact_scan import Site, SiteKind, made_up_fact_sites
from source_scan_support import PACKAGE_FOLDER

# The modules that decode answers of the core, read the dictionaries of the bridge, or turn them into public values.
DECODER_MODULES: tuple[str, ...] = (
    'core/caller_tx.py',
    'core/codec.py',
    'core/durable.py',
    'core/events_conv.py',
    'core/lost_calls.py',
    'core/outcome_map.py',
    'core/refusals.py',
    'core/wire_conv.py',
    'core/wire_fields.py',
    'core/wire_reads.py',
    'core/wire_sends.py',
)

type Key = tuple[str, str, SiteKind, str]

_REFLECTION = (
    'Python reflection: a class or function without this attribute has none by the language, and the empty value is the '
    'language answer, not a fact of the core.'
)
_DETAIL_TEXT = (
    "The human text `detail` of an outcome. The core's message is optional and the empty text is the public form of no "
    'detail.'
)
_OPEN_ABSENT_ERROR_DATA = (
    'OPEN: a declared error with no data is read as the JSON text `null`. The spec has no variant for an error without '
    'data in `EncodedError`.'
)
_OPEN_NIL_KEY_DIGEST = (
    'OPEN: the wire field `limit_key_digest` is required, and a limit without a key has no digest; the nil UUID stands '
    'for it. The wire has no variant for no key.'
)
_OPEN_SIGNAL_NAME = 'OPEN: a signal class with no declared name is encoded with the empty name; it is a defect or a refusal.'
_OPEN_CHANGE_NAME = 'OPEN: a change member with no published name is encoded with the empty name; it is a defect or a refusal.'
_OPEN_HOOK_VERSION = 'OPEN: a hook target that has no version (a task) is encoded with version 1.'

ALLOWED: dict[Key, str] = {
    ('core/wire_reads.py', '_decode_attempt_end', SiteKind.IF_EXPRESSION, "item.error_data.value if isinstance(item.error_data, wo.ReadAttemptsAnsAttemptsItemErrorDataDecoded) else b'null'"): _OPEN_ABSENT_ERROR_DATA,
    ('core/wire_reads.py', '_decode_step_outcome_wire', SiteKind.OR_LITERAL, "msg or ''"): _DETAIL_TEXT,
    ('core/wire_reads.py', '_decode_task_wait_end', SiteKind.OR_LITERAL, "end.error_message or ''"): _DETAIL_TEXT,
    ('core/wire_reads.py', '_decode_workflow_wait_end', SiteKind.OR_LITERAL, "msg or ''"): _DETAIL_TEXT,
    ('core/codec.py', '_expand_generic_alias', SiteKind.GET_DEFAULT, "getattr(alias, '__type_params__', ())"): _REFLECTION,
    ('core/codec.py', 'decode_parsed', SiteKind.GET_DEFAULT, "getattr(origin, '__parameters__', ())"): _REFLECTION,
    ('core/codec.py', '_safe_type_hints', SiteKind.GET_DEFAULT, "getattr(cls, '__annotations__', {})"): _REFLECTION,
    ('core/codec.py', '_walk_wire_type', SiteKind.GET_DEFAULT, "getattr(origin, '__parameters__', ())"): _REFLECTION,
    ('core/codec.py', 'extract_callable_types', SiteKind.GET_DEFAULT, "getattr(fn, '__annotations__', {})"): _REFLECTION,
    ('core/codec.py', 'extract_signal_reply_type', SiteKind.GET_DEFAULT, "getattr(sig_cls, '__orig_bases__', ())"): _REFLECTION,
    ('core/codec.py', '_decode_hook_end_value', SiteKind.IF_EXPRESSION, "cast('dict[str, object]', end_cause) if isinstance(end_cause, dict) else {}"): (
        'The hook input of a step end holds `end_cause` for the end kinds that have a cause and `outcome` for the others; '
        'each branch reads only the member of its kind.'
    ),
    ('core/codec.py', '_decode_hook_end_value', SiteKind.IF_EXPRESSION, "cast('dict[str, object]', outcome) if isinstance(outcome, dict) else {}"): (
        'The hook input of a step end holds `end_cause` for the end kinds that have a cause and `outcome` for the others; '
        'each branch reads only the member of its kind.'
    ),
    ('core/codec.py', '_decode_hook_end_value', SiteKind.IF_EXPRESSION, "reason_str if isinstance(reason_str, str) else ''"): _DETAIL_TEXT,
    ('core/codec.py', 'decode_error_outcome', SiteKind.OR_LITERAL, "message or ''"): _DETAIL_TEXT,
    ('core/codec.py', 'decode_error_outcome', SiteKind.IF_EXPRESSION, "data_bytes if data_bytes is not None else b'null'"): _OPEN_ABSENT_ERROR_DATA,
    ('core/refusals.py', 'decode_refusal_from_record', SiteKind.EMPTY_KEYWORD, "LostWriteWire(new_runs=(), text='', retry=RetryCondition.SAME_CALL_AGAIN, subject=subject, detail=detail, decoder=None)"): (
        'OPEN: a lost write read from a stored refusal record has no run ids and no text form until the core gives a '
        'function of the text form (the same open point as `core/lost_calls.py`).'
    ),
    ('core/durable.py', '_encode_hooks_for', SiteKind.GET_DEFAULT, "getattr(hook._target, 'version', 1)"): _OPEN_HOOK_VERSION,
    ('core/durable.py', 'encode_wait_first_member', SiteKind.GET_DEFAULT, "getattr(member._signal_cls, SIGNAL_NAME_ATTR, '')"): _OPEN_SIGNAL_NAME,
    ('core/durable.py', 'encode_wait_all_early', SiteKind.GET_DEFAULT, "getattr(arr._signal_cls, SIGNAL_NAME_ATTR, '')"): _OPEN_SIGNAL_NAME,
    ('core/durable.py', 'DurableContextEngine.encode_signal', SiteKind.GET_DEFAULT, "getattr(type(payload), SIGNAL_NAME_ATTR, '')"): _OPEN_SIGNAL_NAME,
    ('core/durable.py', 'DurableContextEngine.encode_signal_or_start', SiteKind.GET_DEFAULT, "getattr(type(payload), SIGNAL_NAME_ATTR, '')"): _OPEN_SIGNAL_NAME,
    ('core/durable.py', '_encode_change_member_first', SiteKind.OR_LITERAL, "cm._published_name or ''"): _OPEN_CHANGE_NAME,
    ('core/durable.py', '_encode_change_member_all', SiteKind.OR_LITERAL, "cm._published_name or ''"): _OPEN_CHANGE_NAME,
    ('core/durable.py', '_encode_ctx_declared_limit_send', SiteKind.NIL_UUID, 'uuid.UUID(int=0)'): _OPEN_NIL_KEY_DIGEST,
    ('core/durable.py', '_encode_ctx_declared_limit_start', SiteKind.NIL_UUID, 'uuid.UUID(int=0)'): _OPEN_NIL_KEY_DIGEST,
    ('core/durable.py', '_encode_ctx_declared_limit_sos', SiteKind.NIL_UUID, 'uuid.UUID(int=0)'): _OPEN_NIL_KEY_DIGEST,
    ('core/events_conv.py', '_convert_workflow_notice', SiteKind.IF_EXPRESSION, "notice.reason.value if isinstance(notice.reason, ev.OptionalReasonPresent) else ''"): (
        'OPEN: the notice has an optional reason (`OptionalReasonPresent`), and the public `CommandAppliedEvent.reason` is '
        'a text. An absent reason and an empty reason read the same.'
    ),
    ('core/outcome_map.py', 'failed_write', SiteKind.IF_EXPRESSION, 'refs_of(lost.new_runs) if refs_of is not None else ()'): (
        'A lost write that names runs and has no `refs_of` is a defect (the line before). With no runs named, the empty '
        'tuple is the true value.'
    ),
    ('core/caller_tx.py', '_exec_generic_async', SiteKind.GET_DEFAULT, "getattr(res, 'rowcount', 0)"): 'OPEN: a result of an unknown driver that has no `rowcount` reads as 0 affected rows.',
    ('core/caller_tx.py', '_exec_generic_sync', SiteKind.GET_DEFAULT, "getattr(res, 'rowcount', 0)"): 'OPEN: a result of an unknown driver that has no `rowcount` reads as 0 affected rows.',
    ('core/caller_tx.py', '_exec_generic_async', SiteKind.IF_EXPRESSION, 'int(rc) if isinstance(rc, int) else 0'): 'OPEN: a `rowcount` that is no integer reads as 0 affected rows.',
    ('core/caller_tx.py', '_exec_generic_sync', SiteKind.IF_EXPRESSION, 'int(rc) if isinstance(rc, int) else 0'): 'OPEN: a `rowcount` that is no integer reads as 0 affected rows.',
}


def _sites_by_key(source_by_module: dict[str, str]) -> dict[Key, int]:
    found: Counter[Key] = Counter()
    for module, source in source_by_module.items():
        site: Site
        for site in made_up_fact_sites(source):
            found[(module, site.function, site.kind, site.text)] += 1
    return dict(found)


def _decoder_sources() -> dict[str, str]:
    return {module: (PACKAGE_FOLDER / module).read_text(encoding='utf-8') for module in DECODER_MODULES}


def test_the_decoder_modules_hold_no_made_up_fact_beyond_the_allowed_ones() -> None:
    unlisted = sorted(key for key in _sites_by_key(_decoder_sources()) if key not in ALLOWED)
    assert not unlisted, 'a literal stands in for a fact of the core:\n' + '\n'.join(map(str, unlisted))


def test_every_allowed_site_is_still_in_the_code() -> None:
    found = _sites_by_key(_decoder_sources())
    stale = sorted(key for key in ALLOWED if key not in found)
    assert not stale, 'allowed sites that no longer exist (remove them):\n' + '\n'.join(map(str, stale))


def test_every_allowed_site_has_a_reason() -> None:
    assert all(len(reason) > 30 for reason in ALLOWED.values())


def test_the_scan_finds_each_kind_of_made_up_fact_in_one_wrong_line() -> None:
    wrong_lines: dict[SiteKind, str] = {
        SiteKind.OR_LITERAL: "def f(x: str | None) -> str:\n    return x or ''\n",
        SiteKind.GET_DEFAULT: "def f(d: dict[str, int]) -> int:\n    return d.get('k', 0)\n",
        SiteKind.IF_EXPRESSION: "def f(x: str | None) -> str:\n    return '' if x is None else x\n",
        SiteKind.EMPTY_KEYWORD: "def f() -> object:\n    return make(limit='')\n",
        SiteKind.NIL_UUID: 'def f() -> object:\n    return uuid.UUID(int=0)\n',
        SiteKind.EPOCH: 'def f() -> object:\n    return datetime.fromtimestamp(0, tz)\n',
    }
    assert set(wrong_lines) == set(SiteKind)
    for kind, source in wrong_lines.items():
        assert [site.kind for site in made_up_fact_sites(source)] == [kind], kind


def test_the_scan_passes_a_value_that_is_there_and_a_choice_between_two_literals() -> None:
    right_lines = (
        'def f(x: str | None) -> str:\n    return x if x is not None else other()\n',
        "def f(flag: bool) -> str:\n    return 'A' if flag else 'B'\n",
        "def f(d: dict[str, int]) -> int:\n    return d['k']\n",
        "def f(d: dict[str, int]) -> int | None:\n    return d.get('k')\n",
        "def f(a: int, b: int) -> str:\n    return 'x' if a == b else 'y'\n",
    )
    for source in right_lines:
        assert made_up_fact_sites(source) == [], source
