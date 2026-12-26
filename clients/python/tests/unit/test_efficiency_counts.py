"""Exact count tests for the Python client efficiency catalog (#3062).

Each test asserts the target count (allocations, byte copies, calls, or AST hits) for one
catalog find. On the unfixed program branch, each proven find fails with its measured count.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import ast
import asyncio
import datetime
import enum
import importlib
import json
import pathlib
import re
import sys
import tracemalloc
import typing
import uuid
from collections.abc import Callable, Iterator, MutableMapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import FrameType
from typing import ClassVar, cast, overload

import pytest

import horsies
import horsies._app_calls as app_calls
import horsies._blocking_calls as blocking_calls
import horsies._catalog.events as catalog_events
import horsies._catalog.wire_common as wire_common
import horsies._catalog.wire_context as wire_context
import horsies._context as horsies_context
import horsies._context_calls as context_calls
import horsies._core as _core
import horsies._outcome_support as outcome_support
import horsies.core.caller_tx as caller_tx
import horsies.core.codec as codec
import horsies.core.compile as compile_mod
import horsies.core.declared_members as declared_members
import horsies.core.durable as durable
import horsies.core.events_conv as events_conv
import horsies.core.graph as graph_mod
import horsies.core.held_calls as held_calls
import horsies.core.lost_calls as lost_calls
import horsies.core.refusals as refusals
import horsies.core.run_limit_key as run_limit_key
import horsies.core.text_refusal as text_refusal
import horsies.core.web as web_mod
import horsies.core.wire_reads as wire_reads
import horsies.core.wire_sends as wire_sends
from horsies._outcomes import Ok
from horsies._runs import ChangeToken, EncodedValue, TaskRunId
from horsies.core.bridge_dict import BridgeDict
from horsies.core.pieces import at_once


class _TraceFn(typing.Protocol):
    # SAFETY: matches Python's `sys.settrace` callback protocol `(FrameType, str, object) -> TraceFunction | None`.
    def __call__(self, frame: FrameType, event: str, arg: object) -> _TraceFn | None: ...


def _count_calls[**P, R](fn: Callable[P, R]) -> tuple[Callable[P, R], list[int]]:
    """Wrap `fn` to count invocations while preserving its exact call signature."""
    counter = [0]

    def wrapped(*args: P.args, **kwargs: P.kwargs) -> R:
        counter[0] += 1
        return fn(*args, **kwargs)

    return wrapped, counter


@dataclass(frozen=True, slots=True)
class _SamplePayload:
    a: int
    b: str
    c: list[int]


@dataclass(frozen=True, slots=True)
class _WidePayload:
    k: str
    f01: int = 1
    f02: int = 2
    f03: int = 3
    f04: int = 4
    f05: int = 5
    f06: int = 6
    f07: int = 7
    f08: int = 8
    f09: int = 9
    f10: int = 10
    f11: int = 11
    f12: int = 12
    f13: int = 13
    f14: int = 14
    f15: int = 15
    f16: int = 16
    f17: int = 17
    f18: int = 18
    f19: int = 19


@dataclass(frozen=True, slots=True)
class _WithEncoded:
    raw: EncodedValue


class _SampleEnum(enum.StrEnum):
    ONE = 'one'
    TWO = 'two'
    THREE = 'three'


_SAMPLE_LIMIT = horsies.RunLimit('eff_limit', initial_max_open=4, when_full=horsies.WhenFull.REFUSE)


@horsies.task(
    'eff_sample_task',
    execution=horsies.Execution.SHARED,
    timeout=datetime.timedelta(seconds=10),
    cancel_grace=datetime.timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(1),
    run_limit=_SAMPLE_LIMIT.per_key(field='k'),
)
async def _sample_task(attempt: horsies.AsyncAttempt, payload: _WidePayload) -> horsies.TaskResult[int]:
    _ = attempt
    return Ok(payload.f01)


@horsies.task(
    'eff_simple_task',
    execution=horsies.Execution.SHARED,
    timeout=datetime.timedelta(seconds=10),
    cancel_grace=datetime.timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(1),
)
async def _simple_task(attempt: horsies.AsyncAttempt, payload: _SamplePayload) -> horsies.TaskResult[int]:
    _ = attempt
    return Ok(payload.a)


@horsies.durable_function(
    'eff_sample_df',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=None,
    retention=horsies.Retention.days(1),
)
async def _sample_df(ctx: horsies.AsyncWorkflowContext, payload: int) -> horsies.WorkflowResult[int]:
    _ = ctx
    return Ok(payload)


@horsies.durable_function(
    'eff_limited_df',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=None,
    retention=horsies.Retention.days(1),
    run_limit=_SAMPLE_LIMIT.per_key(field='k'),
)
async def _limited_df(ctx: horsies.AsyncWorkflowContext, payload: _WidePayload) -> horsies.WorkflowResult[int]:
    _ = ctx
    return Ok(payload.f01)


@horsies.task(
    'eff_retrying_task',
    execution=horsies.Execution.SHARED,
    timeout=datetime.timedelta(seconds=10),
    cancel_grace=datetime.timedelta(seconds=1),
    retry=horsies.Retry.fixed(max_attempts=3, delay=datetime.timedelta(seconds=1), on=()),
    retention=horsies.Retention.days(1),
)
async def _retrying_task(attempt: horsies.AsyncAttempt, payload: _SamplePayload) -> horsies.TaskResult[int]:
    _ = attempt
    return Ok(payload.a)


@horsies.database_step_task(
    'eff_db_step',
    timeout=datetime.timedelta(seconds=5),
    retry=horsies.Retry.fixed(max_attempts=3, delay=datetime.timedelta(seconds=1), on=()),
)
async def _sample_db_step(
    tx: horsies.AsyncCallerTransaction[horsies.AsyncStepConnection], payload: _SamplePayload
) -> horsies.DatabaseStepResult[int]:
    _ = tx
    return Ok(payload.a)


def _sample_origin_dict() -> BridgeDict:
    return {'kind': 'SENT_BY_CALLER'}


def _sent_item_dict(run_int: int) -> BridgeDict:
    return {
        'kind': 'sent',
        'run': str(uuid.UUID(int=run_int)),
        'due_at': 1_700_000_000_000_000,
        'route_id': 0,
        'limit': {'kind': 'unlimited'},
    }


# ---------------------------------------------------------------------------
# Bucket V: Per value byte
# ---------------------------------------------------------------------------


def test_f_v01_encode_as_declared_does_not_decode_back(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(declared_members.decode_in_pieces)
    monkeypatch.setattr(declared_members, 'decode_in_pieces', spy)
    res = declared_members.encode_as_declared(_SamplePayload(1, 'hello', [1, 2, 3]), _SamplePayload)
    assert isinstance(res, Ok)
    assert calls[0] == 0, f'F-V01: encode_as_declared called decode_in_pieces {calls[0]} time(s) to discard'


def test_f_v01_task_result_encode_does_not_decode_back(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(compile_mod.decode_in_pieces)
    monkeypatch.setattr(compile_mod, 'decode_in_pieces', spy)
    out = at_once(
        compile_mod._task_result_in_pieces(Ok(_SamplePayload(1, 'ok', [1, 2])), _SamplePayload, codec.WalkWork(limit=1_048_576)),
        None,
    )
    assert out['kind'] == 'OK'
    assert calls[0] == 0, f'F-V01: _task_result_in_pieces called decode_in_pieces {calls[0]} time(s) to discard'


def test_f_v01_set_encode_does_not_encode_elements_twice(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(_core.encode_user_value)
    monkeypatch.setattr(_core, 'encode_user_value', spy)
    res = declared_members.encode_as_declared(set(range(20)), set[int])
    assert isinstance(res, Ok)
    assert calls[0] <= 1, f'F-V01: encoding set of 20 ints called _core.encode_user_value {calls[0]} times (expected <= 1)'


def test_f_v01_nested_encoded_value_does_not_json_loads(monkeypatch: pytest.MonkeyPatch) -> None:
    raw_text = '{"x":1}'
    raw_val = EncodedValue(text=raw_text, size_bytes=len(raw_text))
    spy, calls = _count_calls(json.loads)
    monkeypatch.setattr(json, 'loads', spy)
    res = declared_members.encode_as_declared(_WithEncoded(raw=raw_val), _WithEncoded)
    assert isinstance(res, Ok)
    assert calls[0] == 0, f'F-V01: encoding nested EncodedValue called json.loads {calls[0]} time(s)'


def test_f_v01_mapping_encode_avoids_double_dict_copy(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(codec._members_in_pieces)
    monkeypatch.setattr(codec, '_members_in_pieces', spy)
    mapping = {f'k{i}': i for i in range(100)}
    tracemalloc.start()
    tracemalloc.reset_peak()
    res = at_once(codec.native_in_pieces(mapping, codec.WalkWork(limit=1_048_576), depth=0), None)
    _cur, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert isinstance(res, Ok)
    # One 100-entry dict is ~4.7 KiB; building `text_keyed` AND `out` builds 2 full dicts + 100 Ok wrappers.
    assert calls[0] == 0 and peak < 6_000, (
        f'F-V01: native_in_pieces on 100-entry dict peaked at {peak} bytes ({calls[0]} _members_in_pieces call)'
    )


def test_f_v03_wire_encoder_single_slot_zero_copy() -> None:
    payload = b'x' * 65_536
    enc = wire_common.WireEncoder()
    enc.slot(payload)
    _meta, values = enc.finish({'op': 'test'})
    assert values is payload, 'F-V03: WireEncoder copied single-slot payload bytes instead of zero-copy pass-through'


def test_f_v03_wire_encoder_multi_slot_at_most_one_copy() -> None:
    chunks = [bytes([i]) * 16_384 for i in range(10)]
    total = sum(len(c) for c in chunks)
    tracemalloc.start()
    tracemalloc.reset_peak()
    enc = wire_common.WireEncoder()
    for chunk in chunks:
        enc.slot(chunk)
    _meta, values = enc.finish({'op': 'batch'})
    _current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    assert len(values) == total
    # 1 copy via b''.join peaks near 1x total; bytearray + bytes() peaks at >= 2x total.
    assert peak < int(total * 1.5), (
        f'F-V03: WireEncoder multi-slot peaked at {peak} bytes for {total} payload bytes (>= 2 full copies)'
    )


def test_f_v05_decode_does_not_run_json_loads_intermediate_tree(monkeypatch: pytest.MonkeyPatch) -> None:
    enc = declared_members.encode_as_declared(_SamplePayload(1, 'hello', [1, 2, 3]), _SamplePayload)
    assert isinstance(enc, Ok)
    spy, calls = _count_calls(json.loads)
    monkeypatch.setattr(json, 'loads', spy)
    decoded = codec.decode_bytes(enc.value, _SamplePayload)
    assert isinstance(decoded, Ok)
    assert calls[0] == 0, f'F-V05: decode_bytes called json.loads {calls[0]} time(s) building intermediate JSON tree'


def test_f_v05_decode_caches_enum_reader_without_recomputing_native(monkeypatch: pytest.MonkeyPatch) -> None:
    enc = declared_members.encode_as_declared([_SampleEnum.ONE, _SampleEnum.TWO], list[_SampleEnum])
    assert isinstance(enc, Ok)
    assert isinstance(codec.decode_bytes(enc.value, list[_SampleEnum]), Ok)
    spy, calls = _count_calls(codec.to_json_native)
    monkeypatch.setattr(codec, 'to_json_native', spy)
    for _ in range(5):
        assert isinstance(codec.decode_bytes(enc.value, list[_SampleEnum]), Ok)
    assert calls[0] == 0, f'F-V05: repeated decode of list[Enum] called to_json_native {calls[0]} times (uncached reader)'


def test_f_v05_value_checker_allocates_no_user_record_objects() -> None:
    constructed = 0

    @dataclass(frozen=True, slots=True)
    class _TrackedRecord:
        x: int

        def __post_init__(self) -> None:
            nonlocal constructed
            constructed += 1

    raw = b'{"x":42}'
    checker = compile_mod._make_value_checker(_TrackedRecord)
    constructed = 0
    err = checker(raw)
    assert err is None
    assert constructed == 0, (
        f'F-V05: _make_value_checker constructed {constructed} user record object(s) only to discard them'
    )


def test_f_v05_decode_nested_encoded_value_does_not_reencode_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(_core.encode_user_value)
    monkeypatch.setattr(_core, 'encode_user_value', spy)
    decoded = codec.decode_bytes(b'{"raw":{"a":1,"b":"ok"}}', _WithEncoded)
    assert isinstance(decoded, Ok)
    assert calls[0] == 0, (
        f'F-V05: decode_bytes(..., _WithEncoded) called _core.encode_user_value {calls[0]} time(s) re-encoding parsed JSON'
    )


def test_f_v05_reader_of_caches_list_of_record_readers(monkeypatch: pytest.MonkeyPatch) -> None:
    enc = declared_members.encode_as_declared([_SamplePayload(1, 'a', [1])], list[_SamplePayload])
    assert isinstance(enc, Ok)
    assert isinstance(codec.decode_bytes(enc.value, list[_SamplePayload]), Ok)
    spy, calls = _count_calls(codec._reader_of)
    monkeypatch.setattr(codec, '_reader_of', spy)
    for _ in range(5):
        assert isinstance(codec.decode_bytes(enc.value, list[_SamplePayload]), Ok)
    assert calls[0] <= 1, (
        f'F-V05: 5 decodes of list[_SamplePayload] rebuilt readers via _reader_of {calls[0]} times (expected <= 1)'
    )


def test_f_v07_graph_runtime_build_encodes_node_once_and_never_decodes(monkeypatch: pytest.MonkeyPatch) -> None:
    @horsies.graph(
        'eff_graph',
        version=1,
        execution=horsies.Execution.SHARED,
        deadline=None,
        check_inputs=(1,),
        retention=horsies.Retention.days(1),
    )
    def sample_graph(g: horsies.GraphBuilder, x: int) -> horsies.GraphEnd[int]:
        last = g.task('n0', _simple_task, _SamplePayload(x, 's', [1]))
        for idx in range(1, 5):
            last = g.task(f'n{idx}', _simple_task, _SamplePayload(idx, 's', [idx]), waits_for=horsies.AllOf(last))
        return g.end(output=last, completes_when=horsies.AllOf(last))

    spy_enc, encode_calls = _count_calls(_core.encode_user_value)
    spy_dec, decode_calls = _count_calls(codec.decode_in_pieces)
    builder_fn = compile_mod._wrap_graph_builder(sample_graph)
    monkeypatch.setattr(_core, 'encode_user_value', spy_enc)
    monkeypatch.setattr(codec, 'decode_in_pieces', spy_dec)
    res = builder_fn('eff_graph', 1, b'7', _sample_origin_dict(), _sample_origin_dict())
    assert res['kind'] == 'BLUEPRINT'
    assert decode_calls[0] == 0 and encode_calls[0] <= 5, (
        f'F-V07: 5-node runtime graph build ran {encode_calls[0]} encode_user_value and {decode_calls[0]} decode_in_pieces calls'
    )


def test_f_v08_has_lone_surrogate_does_not_yield_per_character() -> None:
    line_events = 0

    # SAFETY: `sys.settrace` callback takes `(FrameType, str, object)` and returns itself as the trace function.
    def tracer(frame: FrameType, event: str, arg: object) -> _TraceFn | None:
        nonlocal line_events
        _ = (frame, arg)
        if event == 'line':
            line_events += 1
        return tracer

    sample = 'a' * 200
    sys.settrace(tracer)
    try:
        assert not text_refusal.has_lone_surrogate(sample)
    finally:
        sys.settrace(None)
    assert line_events < 20, (
        f'F-V08: has_lone_surrogate ran {line_events} Python line trace events for 200-char string (char-by-char loop)'
    )


@pytest.mark.asyncio
async def test_f_v09_ctx_record_compute_now_does_not_decode_back(monkeypatch: pytest.MonkeyPatch) -> None:
    recorded_bytes = b'{"a":1,"b":"ok","c":[1,2]}'

    class _FakeCoreCtx:
        origin: ClassVar[BridgeDict] = _sample_origin_dict()
        root_origin: ClassVar[BridgeDict] = _sample_origin_dict()

        def __init__(self) -> None:
            self.step = 0

        async def dispatch_wire_async(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
            _ = (meta, values)
            self.step += 1
            if self.step == 1:
                ans_meta = json.dumps({'answer': {'kind': 'compute_now', 'slot': 1}}).encode('utf-8')
                return True, ans_meta, b''
            ans_meta = json.dumps(
                {'answer': {'kind': 'succeeded', 'output': {'offset': 0, 'length': len(recorded_bytes)}}}
            ).encode('utf-8')
            return True, ans_meta, recorded_bytes

    spy_decode, decode_calls = _count_calls(context_calls.decode_recorded_value)
    monkeypatch.setattr(context_calls, 'decode_recorded_value', spy_decode)
    # SAFETY: `_FakeCoreCtx` implements the `CoreDurableContext` attributes and `call_async` used by `ctx.record`.
    engine = durable.DurableContextEngine(cast('_core.CoreDurableContext', _FakeCoreCtx()), 'eff_df')
    ctx = context_calls.AsyncWorkflowContext(engine)

    def compute() -> _SamplePayload:
        return _SamplePayload(1, 'ok', [1, 2])

    res = await ctx.record(compute)
    assert isinstance(res, Ok)
    assert decode_calls[0] == 0, f'F-V09: ctx.record(ComputeNow) called decode_recorded_value {decode_calls[0]} time(s)'


# ---------------------------------------------------------------------------
# Bucket I: Per item / row / event / coroutine step
# ---------------------------------------------------------------------------


def _sample_feed_notice_wire() -> list[object]:
    return [
        'FeedNotice',
        ['ScheduleFireRefused', 'eff_sched', 1_700_000_000_123_456_789, 'STORED_INPUT_UNREADABLE', 1_700_000_000_123_456_789, 1],
    ]


def test_f_i03_feed_read_builds_no_catalog_events_or_parse_position_ffi(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[BridgeDict] = [
        {
            'position': _core.format_feed_position('EVENT', 1, i),
            'at': 1_700_000_000_000_000 + i,
            'notice': _sample_feed_notice_wire(),
        }
        for i in range(20)
    ]
    last_pos = _core.format_feed_position('EVENT', 1, 19)
    meta = json.dumps({'answer': {'kind': 'window', 'events': events, 'last_position': last_pos}}).encode('utf-8')

    spy_ev, decode_event_calls = _count_calls(catalog_events.decode_event)
    spy_pos, parse_pos_calls = _count_calls(_core.parse_feed_position)
    monkeypatch.setattr(catalog_events, 'decode_event', spy_ev)
    monkeypatch.setattr(_core, 'parse_feed_position', spy_pos)
    outcome = wire_reads.decode_read_feed_reply(True, meta, b'')
    assert isinstance(outcome, horsies.FeedWindow)
    assert len(outcome.events) == 20
    assert decode_event_calls[0] == 0 and parse_pos_calls[0] == 0, (
        f'F-I03: 20-event feed read ran {decode_event_calls[0]} catalog decode_event and {parse_pos_calls[0]} parse_feed_position FFI calls'
    )


def test_f_i03_on_notice_decode_avoids_json_loads_and_catalog_event(monkeypatch: pytest.MonkeyPatch) -> None:
    raw_json = json.dumps(_sample_feed_notice_wire())
    spy_loads, loads_calls = _count_calls(json.loads)
    spy_ev, decode_event_calls = _count_calls(catalog_events.decode_event)
    monkeypatch.setattr(json, 'loads', spy_loads)
    monkeypatch.setattr(catalog_events, 'decode_event', spy_ev)
    ev = events_conv.decode_feed_event_raw(raw_json)
    assert ev is not None
    assert loads_calls[0] == 0 and decode_event_calls[0] == 0, (
        f'F-I03: on_notice decode ran {loads_calls[0]} json.loads and {decode_event_calls[0]} catalog decode_event calls'
    )


def test_f_i03_history_read_builds_no_catalog_events(monkeypatch: pytest.MonkeyPatch) -> None:
    run_id = str(uuid.UUID(int=42))
    items: list[BridgeDict] = [
        {
            'at': 1_700_000_000_000_000 + i,
            'notice': [
                'FeedNotice',
                ['WorkflowRun', ['EndHookNotStarted', run_id, ['Absent'], 1, 'RUN_LIMIT_FULL']],
            ],
        }
        for i in range(20)
    ]
    meta = json.dumps({'answer': {'items': items, 'next': None}}).encode('utf-8')
    spy_ev, decode_event_calls = _count_calls(catalog_events.decode_event)
    monkeypatch.setattr(catalog_events, 'decode_event', spy_ev)
    outcome = wire_reads.decode_history_reply(True, meta, b'')
    assert isinstance(outcome, horsies.Found)
    assert len(outcome.value.items) == 20
    assert decode_event_calls[0] == 0, (
        f'F-I03: 20-event decode_history_reply called catalog decode_event {decode_event_calls[0]} times'
    )


def test_f_i04_send_batch_builds_no_temporary_wire_records(monkeypatch: pytest.MonkeyPatch) -> None:
    spy_init, created = _count_calls(wire_common.WireRecord.__init__)
    monkeypatch.setattr(wire_common.WireRecord, '__init__', spy_init)
    items = [horsies.SendItem(_SamplePayload(i, 'x', [i])) for i in range(20)]
    built = wire_sends.build_send_batch_call(_simple_task, items)
    assert isinstance(built, tuple)
    assert created[0] == 0, f'F-I04: 20-item build_send_batch_call allocated {created[0]} temporary WireRecord instances'


def test_f_i04_single_send_and_reply_build_no_wire_records(monkeypatch: pytest.MonkeyPatch) -> None:
    spy_init, created = _count_calls(wire_common.WireRecord.__init__)
    monkeypatch.setattr(wire_common.WireRecord, '__init__', spy_init)
    built = wire_sends.build_send_task_call(
        _simple_task,
        _SamplePayload(1, 'x', [1]),
        key=None,
        start_by=None,
        delay=None,
        priority=None,
        retention=None,
        queue=None,
    )
    assert isinstance(built, tuple)
    reply_meta = json.dumps({'answer': {'item': _sent_item_dict(1)}}).encode('utf-8')
    decoded = wire_sends.decode_send_task_reply(True, reply_meta, b'', _simple_task)
    assert isinstance(decoded, horsies.Sent)
    assert created[0] == 0, (
        f'F-I04: single send request + reply allocated {created[0]} temporary WireRecord instances'
    )


def test_f_i04_wire_decoder_expect_slot_formats_no_paths_on_success(monkeypatch: pytest.MonkeyPatch) -> None:
    formatted_paths: list[str] = []
    orig_expect_int = wire_common.WireDecoder.expect_int

    # SAFETY: matches `WireDecoder.expect_int(self, raw: object, path: str) -> int` boundary decoder signature.
    def spy_expect_int(self: wire_common.WireDecoder, raw: object, path: str) -> int:
        if path.endswith('.offset') or path.endswith('.length'):
            formatted_paths.append(path)
        return orig_expect_int(self, raw, path)

    monkeypatch.setattr(wire_common.WireDecoder, 'expect_int', spy_expect_int)
    dec = wire_common.WireDecoder(b'hello world')
    raw = dec.expect_slot({'offset': 0, 'length': 5}, 'reply.value')
    assert raw == b'hello'
    assert len(formatted_paths) == 0, (
        f'F-I04: WireDecoder.expect_slot eagerly formatted {len(formatted_paths)} error path string(s) on success: {formatted_paths}'
    )


def test_f_i05_normalize_rows_avoids_copy_without_datetime() -> None:
    rows = [(i, 'ok', True) for i in range(50)]
    tracemalloc.start()
    s1 = tracemalloc.take_snapshot()
    out = caller_tx._normalize_rows(rows)
    s2 = tracemalloc.take_snapshot()
    tracemalloc.stop()
    new_blocks = sum(st.count for st in s2.compare_to(s1, 'lineno') if st.count > 0)
    assert len(out) == 50
    assert out is rows or new_blocks == 0, (
        f'F-I05: _normalize_rows allocated {new_blocks} new list block(s) copying 50 rows with zero datetimes'
    )


def test_f_i05_psycopg_caches_dollar_translation(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(caller_tx._translate_dollar_to_psycopg)

    class _FakeCursor:
        rowcount: ClassVar[int] = 1

        def fetchall(self) -> list[tuple[int, ...]]:
            return []

    class _FakeConn:
        # SAFETY: matches `_PsycopgSyncDriver.execute(query, params)` where `params` is a mapping of bind values.
        def execute(self, sql_text: str, params: object) -> _FakeCursor:
            _ = (sql_text, params)
            return _FakeCursor()

    monkeypatch.setattr(caller_tx, '_translate_dollar_to_psycopg', spy)
    stmt = caller_tx._Statement(
        sql='INSERT INTO t VALUES ($1, $2)',
        named_sql='INSERT INTO t VALUES (:p1, :p2)',
        params=[1, 2],
        shape='NO_ROWS',
    )
    for _ in range(10):
        # SAFETY: `_FakeConn` implements `_PsycopgSyncDriver.execute`.
        caller_tx._exec_psycopg_sync(cast('caller_tx._PsycopgSyncDriver', _FakeConn()), stmt)
    assert calls[0] <= 1, f'F-I05: _exec_psycopg_sync ran _translate_dollar_to_psycopg {calls[0]} times for identical SQL'


def test_f_i05_sqlalchemy_does_not_import_or_reparse_per_statement(monkeypatch: pytest.MonkeyPatch) -> None:
    import_calls = 0
    orig_import = importlib.import_module

    def spy_import(name: str, package: str | None = None) -> object:
        nonlocal import_calls
        if name == 'sqlalchemy':
            import_calls += 1
        return orig_import(name, package)

    class _FakeResult:
        rowcount: ClassVar[int] = 1

        def fetchall(self) -> list[tuple[int, ...]]:
            return []

    class _FakeSaConn:
        # SAFETY: matches `_SqlAlchemySyncDriver.execute(clause, params)`.
        def execute(self, clause: object, params: object) -> _FakeResult:
            _ = (clause, params)
            return _FakeResult()

    monkeypatch.setattr(importlib, 'import_module', spy_import)
    stmt = caller_tx._Statement(
        sql='INSERT INTO t VALUES ($1)',
        named_sql='INSERT INTO t VALUES (:p1)',
        params=[1],
        shape='NO_ROWS',
    )
    for _ in range(10):
        # SAFETY: `_FakeSaConn` implements `_SqlAlchemySyncDriver.execute`.
        caller_tx._exec_sqlalchemy_sync(cast('caller_tx._SqlAlchemySyncDriver', _FakeSaConn()), stmt)
    assert import_calls <= 1, (
        f'F-I05: _exec_sqlalchemy_sync called importlib.import_module("sqlalchemy") {import_calls} times across 10 statements'
    )


def test_f_i06_unwrap_step_outcome_avoids_rebuilding_rows_from_lists() -> None:
    rows = tuple((i, 'v', True) for i in range(50))
    outcome: BridgeDict = {'kind': 'ROWS', 'row_count': 50, 'rows': rows, 'has_json': False}
    _ = caller_tx._unwrap_step_outcome(outcome)
    tracemalloc.start()
    s1 = tracemalloc.take_snapshot()
    res = caller_tx._unwrap_step_outcome(outcome)
    s2 = tracemalloc.take_snapshot()
    tracemalloc.stop()
    new_blocks = sum(st.count for st in s2.compare_to(s1, 'lineno') if st.count > 0)
    assert len(res.rows) == 50
    assert res.rows is rows
    assert new_blocks <= 5, (
        f'F-I06: _unwrap_step_outcome allocated {new_blocks} new blocks rebuilding 50 rows from Rust'
    )


def test_f_i07_runtime_graph_build_calls_no_caller_site_or_cwd(monkeypatch: pytest.MonkeyPatch) -> None:
    @horsies.graph(
        'eff_graph_sites',
        version=1,
        execution=horsies.Execution.SHARED,
        deadline=None,
        check_inputs=(1,),
        retention=horsies.Retention.days(1),
    )
    def ten_node_graph(g: horsies.GraphBuilder, x: int) -> horsies.GraphEnd[int]:
        last = g.task('n0', _simple_task, _SamplePayload(x, 's', [1]))
        for idx in range(1, 10):
            last = g.task(f'n{idx}', _simple_task, _SamplePayload(idx, 's', [idx]), waits_for=horsies.AllOf(last))
        return g.end(output=last, completes_when=horsies.AllOf(last))

    spy_site, site_calls = _count_calls(graph_mod.caller_site)
    spy_cwd, cwd_calls = _count_calls(pathlib.Path.cwd)
    builder_fn = compile_mod._wrap_graph_builder(ten_node_graph)
    monkeypatch.setattr(graph_mod, 'caller_site', spy_site)
    monkeypatch.setattr(pathlib.Path, 'cwd', staticmethod(spy_cwd))
    res = builder_fn('eff_graph_sites', 1, b'1', _sample_origin_dict(), _sample_origin_dict())
    assert res['kind'] == 'BLUEPRINT'
    assert site_calls[0] == 0 and cwd_calls[0] == 0, (
        f'F-I07: 10-node runtime graph build called caller_site {site_calls[0]} times and Path.cwd() {cwd_calls[0]} times'
    )


@pytest.mark.asyncio
async def test_f_i08_send_batch_scans_items_once_without_otel() -> None:
    class _CountingSeq(Sequence[horsies.SendItem[_SamplePayload]]):
        def __init__(self, data: list[horsies.SendItem[_SamplePayload]]) -> None:
            self._data = data
            self.iter_passes = 0

        def __len__(self) -> int:
            return len(self._data)

        @overload
        def __getitem__(self, index: int) -> horsies.SendItem[_SamplePayload]: ...

        @overload
        def __getitem__(self, index: slice) -> Sequence[horsies.SendItem[_SamplePayload]]: ...

        def __getitem__(
            self, index: int | slice
        ) -> horsies.SendItem[_SamplePayload] | Sequence[horsies.SendItem[_SamplePayload]]:
            return self._data[index]

        def __iter__(self) -> Iterator[horsies.SendItem[_SamplePayload]]:
            self.iter_passes += 1
            return iter(self._data)

    class _FakeCore:
        async def run_wire_async(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
            _ = (meta, values)
            reply = json.dumps({'answer': {'items': [_sent_item_dict(i + 1) for i in range(10)]}}).encode('utf-8')
            return True, reply, b''

    app = app_calls.AsyncHorsies(
        # SAFETY: `_FakeCore` provides `run_wire_async` used by `AsyncHorsies.send_batch`.
        cast('_core.CoreClient', _FakeCore()),
        horsies.Definitions(),
        horsies.Database(url='postgresql://postgres@127.0.0.1:55433/postgres'),
        None,
        None,
    )
    seq = _CountingSeq([horsies.SendItem(_SamplePayload(i, 'a', [i])) for i in range(10)])
    outcome = await app.send_batch(_simple_task, seq)
    assert isinstance(outcome, horsies.BatchSent)
    assert seq.iter_passes == 1, (
        f'F-I08: send_batch iterated items {seq.iter_passes} times (extra _queue_name_for_batch scan)'
    )


def test_f_i08_send_batch_encodes_run_limit_once(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(wire_sends._run_limit_to_send)
    monkeypatch.setattr(wire_sends, '_run_limit_to_send', spy)
    items = [horsies.SendItem(_WidePayload(k=f'k{i}')) for i in range(20)]
    built = wire_sends.build_send_batch_call(_sample_task, items)
    assert isinstance(built, tuple)
    assert calls[0] <= 1, f'F-I08: 20-item build_send_batch_call called _run_limit_to_send {calls[0]} times (expected <= 1)'


def test_f_i08_start_batch_encodes_run_limit_once(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(wire_sends.encode_run_limit)
    monkeypatch.setattr(wire_sends, 'encode_run_limit', spy)
    items = [horsies.StartItem(_WidePayload(k=f'k{i}')) for i in range(20)]
    built = wire_sends.build_start_batch_call(_limited_df, items)
    assert isinstance(built, tuple)
    assert calls[0] <= 1, f'F-I08: 20-item build_start_batch_call called encode_run_limit {calls[0]} times (expected <= 1)'


def test_f_i08_start_steps_formats_no_item_labels_and_builds_among_once(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCoreCtx:
        origin: ClassVar[BridgeDict] = _sample_origin_dict()
        root_origin: ClassVar[BridgeDict] = _sample_origin_dict()

    spy_names, among_calls = _count_calls(durable._names_of)
    eager_labels = 0
    orig_enc = durable.encoded_step_input
    orig_limit = durable._step_limit_key

    # SAFETY: matches `durable.encoded_step_input` signature to count eagerly formatted item labels.
    def spy_enc(
        value: object, where: str, what: str, *, declared: object
    ) -> wire_context.CtxRunStepReqPlainInput:
        nonlocal eager_labels
        if 'item ' in what:
            eager_labels += 1
        return orig_enc(value, where, what, declared=declared)

    # SAFETY: matches `durable._step_limit_key` signature to count eagerly formatted item subject labels.
    def spy_limit(
        run_limit: horsies.RunLimit | horsies.KeyedRunLimit | None, input_val: object, subject: str
    ) -> bytes | None:
        nonlocal eager_labels
        if 'item ' in subject:
            eager_labels += 1
        return orig_limit(run_limit, input_val, subject)

    monkeypatch.setattr(durable, '_names_of', spy_names)
    monkeypatch.setattr(durable, 'encoded_step_input', spy_enc)
    monkeypatch.setattr(durable, '_step_limit_key', spy_limit)
    # SAFETY: `_FakeCoreCtx` provides the origin fields read by `DurableContextEngine.__init__`.
    engine = durable.DurableContextEngine(cast('_core.CoreDurableContext', _FakeCoreCtx()), 'eff_df')
    items = [horsies.StepItem(_SamplePayload(i, 'a', [i])) for i in range(1_005)]
    chunks = list(engine.encode_start_steps(_simple_task, items, among=(_simple_task,)))
    assert len(chunks) == 2
    assert eager_labels == 0 and among_calls[0] <= 1, (
        f'F-I08: encode_start_steps eagerly formatted {eager_labels} item label strings and called _names_of {among_calls[0]} times'
    )


# ---------------------------------------------------------------------------
# Bucket C: Per call
# ---------------------------------------------------------------------------


def test_f_c02_blocking_has_running_loop_raises_zero_exceptions() -> None:
    exceptions = 0

    # SAFETY: `sys.settrace` callback takes `(FrameType, str, object)` and returns itself as the trace function.
    def tracer(frame: FrameType, event: str, arg: object) -> _TraceFn | None:
        nonlocal exceptions
        _ = (frame, arg)
        if event == 'exception':
            exceptions += 1
        return tracer

    sys.settrace(tracer)
    try:
        assert not blocking_calls._has_running_loop()
    finally:
        sys.settrace(None)
    assert exceptions == 0, f'F-C02: _has_running_loop raised {exceptions} RuntimeError exception(s) on normal blocking call'


@pytest.mark.asyncio
async def test_f_c03_app_send_builds_no_decoder_closure_and_skips_otel_when_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    decoder_calls = [0]
    existing_decoder = getattr(app_calls, '_decoder', None)
    if callable(existing_decoder):
        spy_dec, decoder_calls = _count_calls(existing_decoder)
        monkeypatch.setattr(app_calls, '_decoder', spy_dec)
    spy_metrics, metrics_calls = _count_calls(app_calls.get_producer_metrics)

    class _FakeCore:
        async def run_wire_async(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
            _ = (meta, values)
            reply = json.dumps({'answer': {'item': _sent_item_dict(1)}}).encode('utf-8')
            return True, reply, b''

    monkeypatch.setattr(app_calls, 'get_producer_metrics', spy_metrics)
    app = app_calls.AsyncHorsies(
        # SAFETY: `_FakeCore` provides `run_wire_async` used by `AsyncHorsies.send`.
        cast('_core.CoreClient', _FakeCore()),
        horsies.Definitions(),
        horsies.Database(url='postgresql://postgres@127.0.0.1:55433/postgres'),
        None,
        None,
    )
    out = await app.send(_simple_task, _SamplePayload(1, 'a', [1]))
    assert isinstance(out, horsies.Sent)
    assert decoder_calls[0] == 0 and metrics_calls[0] == 0, (
        f'F-C03: AsyncHorsies.send allocated {decoder_calls[0]} _decoder closure(s) and called get_producer_metrics {metrics_calls[0]} time(s)'
    )


def test_f_c03_tx_calls_have_no_tracked_wrapper_outside_body() -> None:
    wrapped = sum(
        1
        for method in (
            app_calls.AsyncNoWaitApp.send,
            app_calls.AsyncCallsNow.send,
            app_calls.AsyncCallsAfterCommit.send_keyed,
            app_calls.AsyncOutboxCallsAfterCommit.send,
        )
        if hasattr(method, '__wrapped__')
    )
    assert wrapped == 0, (
        f'F-C03: {wrapped} async call classes wrap every method in an extra _tracked coroutine frame'
    )


def test_f_c04_inline_step_does_not_call_stored_step_options_per_call(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCoreCtx:
        origin: ClassVar[BridgeDict] = _sample_origin_dict()
        root_origin: ClassVar[BridgeDict] = _sample_origin_dict()

    spy, calls = _count_calls(_core.stored_step_options)
    monkeypatch.setattr(_core, 'stored_step_options', spy)
    # SAFETY: `_FakeCoreCtx` provides the origin fields read by `DurableContextEngine.__init__`.
    engine = durable.DurableContextEngine(cast('_core.CoreDurableContext', _FakeCoreCtx()), 'eff_df')
    for _ in range(10):
        engine.encode_run_inline_step(_retrying_task, _SamplePayload(1, 'a', [1]), (), None)
    assert calls[0] <= 1, (
        f'F-C04: 10 encode_run_inline_step calls invoked _core.stored_step_options {calls[0]} times (expected <= 1)'
    )


def test_f_c04_database_step_does_not_call_stored_step_options_per_call(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCoreCtx:
        origin: ClassVar[BridgeDict] = _sample_origin_dict()
        root_origin: ClassVar[BridgeDict] = _sample_origin_dict()

    spy, calls = _count_calls(_core.stored_step_options)
    monkeypatch.setattr(_core, 'stored_step_options', spy)
    # SAFETY: `_FakeCoreCtx` provides the origin fields read by `DurableContextEngine.__init__`.
    engine = durable.DurableContextEngine(cast('_core.CoreDurableContext', _FakeCoreCtx()), 'eff_df')
    for _ in range(10):
        engine.encode_run_database_step(_sample_db_step, _SamplePayload(1, 'a', [1]), (), None)
    assert calls[0] <= 1, (
        f'F-C04: 10 encode_run_database_step calls invoked _core.stored_step_options {calls[0]} times (expected <= 1)'
    )


def test_f_c05_run_limit_key_does_not_copy_all_input_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    from horsies.core import input_fields

    spy, calls = _count_calls(input_fields.top_level_fields)
    monkeypatch.setattr(input_fields, 'top_level_fields', spy)
    res = run_limit_key.limit_key_json(_SAMPLE_LIMIT.per_key(field='k'), _WidePayload(k='tenant-1'), 'test')
    assert isinstance(res, Ok)
    assert calls[0] == 0, f'F-C05: limit_key_json called top_level_fields {calls[0]} time(s) copying all 20 dataclass fields'


def test_f_c05_run_limit_key_encoded_value_does_not_json_loads_full_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    raw_text = '{"k":"tenant-1","big":[1,2,3,4,5,6,7,8,9,10]}'
    raw = EncodedValue(text=raw_text, size_bytes=len(raw_text))
    spy, calls = _count_calls(json.loads)
    monkeypatch.setattr(json, 'loads', spy)
    res = run_limit_key.limit_key_json(_SAMPLE_LIMIT.per_key(field='k'), raw, 'test')
    assert isinstance(res, Ok)
    assert calls[0] == 0, f'F-C05: limit_key_json on EncodedValue called json.loads {calls[0]} time(s) on full payload'


@pytest.mark.asyncio
async def test_f_c06_durable_finish_allocates_no_lambda_closure(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCoreCtx:
        origin: ClassVar[BridgeDict] = _sample_origin_dict()
        root_origin: ClassVar[BridgeDict] = _sample_origin_dict()

        async def dispatch_wire_async(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
            _ = (meta, values)
            return True, json.dumps({'answer': True}).encode('utf-8'), b''

    # SAFETY: `_FakeCoreCtx` provides origin fields and `dispatch_wire_async` used by `_call_async`.
    engine = durable.DurableContextEngine(cast('_core.CoreDurableContext', _FakeCoreCtx()), 'eff_df')
    spy_reading, reading_calls = _count_calls(durable.DurableContextEngine.reading)
    monkeypatch.setattr(durable.DurableContextEngine, 'reading', spy_reading)
    meta, values = wire_context.encode_ctx_patch_applies(wire_context.CtxPatchAppliesReq(patch_id='p'))
    for _ in range(3):
        await engine._call_async(meta, values, wire_context.decode_ctx_patch_applies_answer, call=horsies.CallName.START)
    assert reading_calls[0] == 0, (
        f'F-C06: DurableContextEngine._finish allocated {reading_calls[0]} lambda closure(s) across 3 calls'
    )


def test_f_c06_change_wait_reads_change_token_at_most_once(monkeypatch: pytest.MonkeyPatch) -> None:
    run_uuid = uuid.UUID(int=1)
    token_text = _core.format_state_change_token(run_uuid, 5)
    parsed = ChangeToken.parse(token_text)
    assert isinstance(parsed, Ok)
    spy, calls = _count_calls(_core.read_change_token)
    monkeypatch.setattr(_core, 'read_change_token', spy)
    wf_ref = _sample_df.ref(horsies.WorkflowRunId._from_uuid(run_uuid))
    member = horsies.ChangeOf.state(wf_ref, after=parsed.value)
    _encoded = durable.encode_wait_all_member(member)
    assert isinstance(member, horsies_context._ChangeMember)
    durable._seen_before(member)
    assert calls[0] <= 1, (
        f'F-C06: change wait called _core.read_change_token {calls[0]} times on an already-parsed ChangeToken'
    )


def test_f_c06_record_return_type_caches_type_hints(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(typing.get_type_hints)

    def compute() -> int:
        return 1

    monkeypatch.setattr(typing, 'get_type_hints', spy)
    for _ in range(5):
        assert context_calls._record_return_type(compute) is int
    assert calls[0] <= 1, f'F-C06: _record_return_type called typing.get_type_hints {calls[0]} times for the same function'


def test_f_c07_no_local_imports_in_hot_runtime_modules() -> None:
    pkg_root = Path(horsies.__file__).resolve().parent
    hot_rel = (
        '_app_calls.py',
        '_blocking_calls.py',
        '_context_calls.py',
        '_outcome_support.py',
        'core/wire_sends.py',
        'core/wire_reads.py',
        'core/events_conv.py',
        'core/durable.py',
        'core/retry_wire.py',
        'core/start_by.py',
        'core/codec.py',
    )
    local_imports = 0
    for rel in hot_rel:
        tree = ast.parse((pkg_root / rel).read_text(encoding='utf-8'))
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                for child in ast.walk(node):
                    if isinstance(child, (ast.Import, ast.ImportFrom)):
                        local_imports += 1
    assert local_imports == 0, f'F-C07: found {local_imports} function-local import(s) in hot runtime modules'


def test_f_c08_value_codec_context_avoids_task_run_id_parse_ffi(monkeypatch: pytest.MonkeyPatch) -> None:
    tid = TaskRunId._from_uuid(uuid.UUID(int=99))
    spy, calls = _count_calls(_core.parse_task_run_id)
    monkeypatch.setattr(_core, 'parse_task_run_id', spy)

    class _NoopCodec:
        def encode(self, data: bytes, context: horsies.CodecContext) -> bytes:
            _ = context
            return data

        def decode(self, data: bytes, context: horsies.CodecContext) -> bytes:
            _ = context
            return data

    adapter = codec.ValueCodecBridgeAdapter(_NoopCodec())
    ctx = adapter._build_context({'role': 'INPUT', 'root_kind': 'TASK_RUN', 'root_bytes': tid._uuid.bytes})
    assert ctx.root == tid
    assert calls[0] == 0, f'F-C08: ValueCodecBridgeAdapter._build_context called _core.parse_task_run_id FFI {calls[0]} time(s) per value'


@pytest.mark.asyncio
async def test_f_c09_asgi_web_ui_scans_headers_once(monkeypatch: pytest.MonkeyPatch) -> None:
    class _CountingHeaders(Sequence[tuple[bytes, bytes]]):
        def __init__(self, items: list[tuple[bytes, bytes]]) -> None:
            self._items = items
            self.iter_passes = 0

        def __len__(self) -> int:
            return len(self._items)

        @overload
        def __getitem__(self, index: int) -> tuple[bytes, bytes]: ...

        @overload
        def __getitem__(self, index: slice) -> Sequence[tuple[bytes, bytes]]: ...

        def __getitem__(self, index: int | slice) -> tuple[bytes, bytes] | Sequence[tuple[bytes, bytes]]:
            return self._items[index]

        def __iter__(self) -> Iterator[tuple[bytes, bytes]]:
            self.iter_passes += 1
            return iter(self._items)

    class _FakeResp:
        status: ClassVar[int] = 200
        headers: ClassVar[list[tuple[str, str]]] = [('content-type', 'text/plain')]
        body: ClassVar[bytes] = b'ok'

    class _FakeAccess:
        need: ClassVar[str] = 'VIEW'

    class _FakeHandler:
        max_request_body_bytes: ClassVar[int] = 1_048_576

        def route_access(self, method: str, path: str) -> _FakeAccess:
            _ = (method, path)
            return _FakeAccess()

        # SAFETY: stub for `_core.WebHandler.handle_async`, ignores request object.
        async def handle_async(self, req: object) -> _FakeResp:
            _ = req
            return _FakeResp()

    # SAFETY: stub constructor for `_core.WebHandler` in unit test.
    def _make_handler(*args: object, **kwargs: object) -> _FakeHandler:
        _ = (args, kwargs)
        return _FakeHandler()

    # SAFETY: stub constructor for `_core.AccessGrant` and `_core.WebRequest` in unit test.
    def _make_obj(*args: object, **kwargs: object) -> object:
        _ = (args, kwargs)
        return object()

    monkeypatch.setattr(_core, 'WebHandler', _make_handler)
    monkeypatch.setattr(_core, 'AccessGrant', _make_obj)
    monkeypatch.setattr(_core, 'WebRequest', _make_obj)
    # SAFETY: stubbed `WebHandler` does not dereference the `CoreClient` argument.
    asgi = web_mod.AsgiWebUi(cast('_core.CoreClient', object()), allow_commands=False)
    headers = _CountingHeaders([(b'host', b'localhost'), (b'accept', b'*/*')])
    # SAFETY: ASGI message dicts follow the ASGI 3.0 spec mapping keys to heterogeneous values.
    sent: list[MutableMapping[str, object]] = []

    # SAFETY: ASGI `receive` callable returns an ASGI message mapping.
    async def receive() -> MutableMapping[str, object]:
        return {'type': 'http.request', 'body': b'', 'more_body': False}

    # SAFETY: ASGI `send` callable accepts an ASGI message mapping.
    async def send(msg: MutableMapping[str, object]) -> None:
        sent.append(msg)

    scope: BridgeDict = {
        'type': 'http',
        'method': 'GET',
        'path': '/',
        'query_string': b'',
        'headers': headers,
    }
    await asgi(scope, receive, send)
    assert len(sent) == 2
    assert headers.iter_passes == 1, f'F-C09: AsgiWebUi scanned ASGI headers {headers.iter_passes} times (expected 1)'


@pytest.mark.asyncio
async def test_f_c09_asgi_web_ui_reuses_access_grant_across_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeResp:
        status: ClassVar[int] = 200
        headers: ClassVar[list[tuple[str, str]]] = [('content-type', 'text/plain')]
        body: ClassVar[bytes] = b'ok'

    class _FakeAccess:
        need: ClassVar[str] = 'VIEW'

    class _FakeHandler:
        max_request_body_bytes: ClassVar[int] = 1_048_576

        def route_access(self, method: str, path: str) -> _FakeAccess:
            _ = (method, path)
            return _FakeAccess()

        # SAFETY: stub for `_core.WebHandler.handle_async`.
        async def handle_async(self, req: object) -> _FakeResp:
            _ = req
            return _FakeResp()

    grant_allocs = 0

    # SAFETY: stub for `_core.WebHandler`.
    def _make_handler(*args: object, **kwargs: object) -> _FakeHandler:
        _ = (args, kwargs)
        return _FakeHandler()

    # SAFETY: stub for `_core.AccessGrant` counting per-request allocations.
    def _make_grant(*args: object, **kwargs: object) -> object:
        nonlocal grant_allocs
        _ = (args, kwargs)
        grant_allocs += 1
        return object()

    # SAFETY: stub for `_core.WebRequest`.
    def _make_req(*args: object, **kwargs: object) -> object:
        _ = (args, kwargs)
        return object()

    monkeypatch.setattr(_core, 'WebHandler', _make_handler)
    monkeypatch.setattr(_core, 'AccessGrant', _make_grant)
    monkeypatch.setattr(_core, 'WebRequest', _make_req)
    # SAFETY: stubbed `WebHandler` does not dereference `CoreClient`.
    asgi = web_mod.AsgiWebUi(cast('_core.CoreClient', object()), allow_commands=False)

    # SAFETY: ASGI `receive` callable.
    async def receive() -> MutableMapping[str, object]:
        return {'type': 'http.request', 'body': b'', 'more_body': False}

    # SAFETY: ASGI `send` callable.
    async def send(msg: MutableMapping[str, object]) -> None:
        _ = msg

    scope: BridgeDict = {'type': 'http', 'method': 'GET', 'path': '/', 'query_string': b'', 'headers': []}
    for _ in range(5):
        await asgi(scope, receive, send)
    assert grant_allocs <= 1, (
        f'F-C09: AsgiWebUi allocated {grant_allocs} fresh AccessGrant objects across 5 identical requests'
    )


# ---------------------------------------------------------------------------
# Bucket S: Per attempt / wake-up / startup / cold path
# ---------------------------------------------------------------------------


def test_f_s01_async_attempt_init_does_not_decode_origins_eagerly(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCoreAttempt:
        task_run_id: ClassVar[str] = str(uuid.UUID(int=1))
        worker_id: ClassVar[int] = 1
        origin: ClassVar[BridgeDict] = _sample_origin_dict()
        root_origin: ClassVar[BridgeDict] = _sample_origin_dict()

    spy, calls = _count_calls(context_calls.decode_origin_dict)
    monkeypatch.setattr(context_calls, 'decode_origin_dict', spy)
    # SAFETY: `_FakeCoreAttempt` provides the attributes read by `AsyncAttempt.__init__`.
    _attempt = context_calls.AsyncAttempt(cast('_core.CoreAttempt', _FakeCoreAttempt()))
    assert calls[0] == 0, f'F-S01: AsyncAttempt.__init__ eagerly called decode_origin_dict {calls[0]} time(s)'


def test_f_s01_async_attempt_init_avoids_eager_writer_lock_and_app(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCoreAttempt:
        task_run_id: ClassVar[str] = str(uuid.UUID(int=1))
        worker_id: ClassVar[int] = 1
        origin: ClassVar[BridgeDict] = _sample_origin_dict()
        root_origin: ClassVar[BridgeDict] = _sample_origin_dict()

    spy_lock, lock_calls = _count_calls(asyncio.Lock)
    spy_app, app_inits = _count_calls(app_calls.AsyncNoWaitApp.__init__)
    monkeypatch.setattr(asyncio, 'Lock', spy_lock)
    monkeypatch.setattr(app_calls.AsyncNoWaitApp, '__init__', spy_app)
    # SAFETY: `_FakeCoreAttempt` provides the attributes read by `AsyncAttempt.__init__`.
    _attempt = context_calls.AsyncAttempt(cast('_core.CoreAttempt', _FakeCoreAttempt()))
    assert lock_calls[0] == 0 and app_inits[0] == 0, (
        f'F-S01: AsyncAttempt.__init__ eagerly allocated {lock_calls[0]} asyncio.Lock and {app_inits[0]} AsyncNoWaitApp'
    )


def test_f_s01_durable_engine_init_does_not_decode_origins_eagerly(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCoreCtx:
        origin: ClassVar[BridgeDict] = _sample_origin_dict()
        root_origin: ClassVar[BridgeDict] = _sample_origin_dict()

    spy, calls = _count_calls(durable.decode_origin_dict)
    monkeypatch.setattr(durable, 'decode_origin_dict', spy)
    # SAFETY: `_FakeCoreCtx` provides the origin attributes read by `DurableContextEngine.__init__`.
    _engine = durable.DurableContextEngine(cast('_core.CoreDurableContext', _FakeCoreCtx()), 'eff_df')
    assert calls[0] == 0, f'F-S01: DurableContextEngine.__init__ eagerly called decode_origin_dict {calls[0]} time(s)'


def test_f_s02_judge_body_end_allocates_no_lists_when_ledger_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    ledger = outcome_support.LookedAtLedger()
    spy_answers, answers_calls = _count_calls(outcome_support._answers_of_the_body)
    monkeypatch.setattr(outcome_support, '_answers_of_the_body', spy_answers)
    end = outcome_support.judge_body_end(Ok(1), ledger)
    assert isinstance(end, outcome_support.BodyEndClean)
    assert answers_calls[0] == 0, (
        f'F-S02: judge_body_end called _answers_of_the_body ({answers_calls[0]}x) and built open lists on an empty ledger'
    )


def test_f_s02_track_if_failed_avoids_getattr_on_normal_outcome() -> None:
    lookups = 0

    class _NormalOutcome:
        def __getattr__(self, name: str) -> None:
            nonlocal lookups
            if name == 'answer':
                lookups += 1
            raise AttributeError(name)

    val = _NormalOutcome()
    assert outcome_support.track_if_failed(val, 'send') is val
    assert lookups == 0, (
        f'F-S02: track_if_failed probed getattr(value, "answer") {lookups} time(s) on a normal non-First outcome'
    )


def test_f_s03_create_compiles_config_and_parses_durable_ast_once(monkeypatch: pytest.MonkeyPatch) -> None:
    spy_cfg, config_calls = _count_calls(compile_mod.compile_client_config)
    spy_parse, ast_calls = _count_calls(ast.parse)

    # SAFETY: stub for `_core.CoreClient.create` returning a sentinel handle without opening connections.
    def fake_create(_inputs: BridgeDict) -> tuple[object, None]:
        return (object(), None)

    monkeypatch.setattr(compile_mod, 'compile_client_config', spy_cfg)
    monkeypatch.setattr(ast, 'parse', spy_parse)
    monkeypatch.setattr(_core.CoreClient, 'create', staticmethod(fake_create))
    defs = horsies.Definitions(workflows=(_sample_df,))
    out = horsies.AsyncHorsies.create(
        defs,
        database=horsies.Database(url='postgresql://postgres@127.0.0.1:55433/postgres'),
    )
    assert isinstance(out, Ok)
    assert config_calls[0] <= 1 and ast_calls[0] <= 1, (
        f'F-S03: AsyncHorsies.create ran compile_client_config {config_calls[0]} times and ast.parse {ast_calls[0]} times for 1 durable function'
    )


def test_f_s03_with_give_up_after_computes_segment_limits_once(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCore:
        def with_give_up_after(self, micros: int) -> _FakeCore:
            _ = micros
            return self

    defs = horsies.Definitions(workflows=(_sample_df,))
    app = app_calls.AsyncHorsies(
        # SAFETY: `_FakeCore` implements `with_give_up_after` used by `AsyncHorsies.with_give_up_after`.
        cast('_core.CoreClient', _FakeCore()),
        defs,
        horsies.Database(url='postgresql://postgres@127.0.0.1:55433/postgres'),
        None,
        None,
    )
    spy, calls = _count_calls(app_calls._workflow_segment_limits)
    monkeypatch.setattr(app_calls, '_workflow_segment_limits', spy)
    _cloned = app.with_give_up_after(datetime.timedelta(seconds=2))
    assert calls[0] <= 1, f'F-S03: with_give_up_after called _workflow_segment_limits {calls[0]} times (expected <= 1)'


def test_f_s04_parse_lost_call_makes_one_ffi_call(monkeypatch: pytest.MonkeyPatch) -> None:
    ffi_calls = 0

    def spy_subtag(text: str) -> str:
        nonlocal ffi_calls
        _ = text
        ffi_calls += 1
        return 'TASK_SEND'

    def spy_runs(text: str) -> BridgeDict:
        nonlocal ffi_calls
        _ = text
        ffi_calls += 1
        return {'kind': 'TASK', 'task_name': 'eff_simple_task', 'runs': [uuid.UUID(int=1)]}

    def spy_parse(text: str) -> tuple[str, BridgeDict]:
        nonlocal ffi_calls
        _ = text
        ffi_calls += 1
        return 'TASK_SEND', {'kind': 'TASK', 'task_name': 'eff_simple_task', 'runs': [uuid.UUID(int=1)]}

    monkeypatch.setattr(_core, 'lost_call_subtag', spy_subtag)
    monkeypatch.setattr(_core, 'lost_call_runs', spy_runs)
    monkeypatch.setattr(_core, 'lost_call_parse', spy_parse, raising=False)
    res = lost_calls._read_text('lc_fake')
    assert isinstance(res, tuple)
    assert ffi_calls <= 1, f'F-S04: lost_calls._read_text made {ffi_calls} FFI calls parsing the same text twice'


def test_f_s04_held_calls_uses_no_regex_per_call(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(re.sub)

    class _FakeVerbTaskSend:
        pass

    monkeypatch.setattr(re, 'sub', spy)
    verb = held_calls._verb_of_wire(_FakeVerbTaskSend(), 'test')
    assert verb is held_calls.HeldVerb.TASK_SEND
    assert calls[0] == 0, f'F-S04: held_calls._verb_of_wire ran re.sub {calls[0]} time(s) per call'


def test_f_s04_refusal_code_lookup_does_not_scan_enums(monkeypatch: pytest.MonkeyPatch) -> None:
    target_code = list(horsies.InvalidCallCode)[-1]
    iterations = 0
    orig_iter = enum.EnumType.__iter__

    def spy_iter[E: enum.Enum](cls: type[E]) -> Iterator[E]:
        nonlocal iterations
        for member in orig_iter(cls):
            iterations += 1
            yield member

    monkeypatch.setattr(enum.EnumType, '__iter__', spy_iter)
    found = refusals._refusal_code(target_code.value)
    assert found is target_code
    assert iterations == 0, (
        f'F-S04: refusals._refusal_code linearly scanned {iterations} enum members instead of O(1) dict lookup'
    )


def test_f_s05_all_non_exempt_classes_have_slots() -> None:
    pkg_root = Path(horsies.__file__).resolve().parent
    exempt_bases = {
        'Enum',
        'StrEnum',
        'IntEnum',
        'Exception',
        'BaseException',
        'Protocol',
        'TypedDict',
        'NamedTuple',
        'type',
        'LookedAtKind',
        'FailedOutcomeKind',
        'ThreadPoolExecutor',
        'WireRecord',
    }
    missing_handwritten: list[str] = []
    for path in sorted(pkg_root.rglob('*.py')):
        rel = path.relative_to(pkg_root).as_posix()
        tree = ast.parse(path.read_text(encoding='utf-8'))
        for node in ast.walk(tree):
            if not isinstance(node, ast.ClassDef):
                continue
            if node.name.endswith('Error') or node.name in {'GraphBuildMistake', 'WireRecord'}:
                continue
            base_names = {
                b.id if isinstance(b, ast.Name) else b.attr
                for b in node.bases
                if isinstance(b, (ast.Name, ast.Attribute))
            }
            if base_names & exempt_bases:
                continue
            has_slots = any(
                isinstance(stmt, ast.Assign)
                and any(isinstance(t, ast.Name) and t.id == '__slots__' for t in stmt.targets)
                for stmt in node.body
            )
            has_dc_slots = any(
                isinstance(dec, ast.Call)
                and (
                    (isinstance(dec.func, ast.Name) and dec.func.id == 'dataclass')
                    or (isinstance(dec.func, ast.Attribute) and dec.func.attr == 'dataclass')
                )
                and any(
                    kw.arg == 'slots' and isinstance(kw.value, ast.Constant) and kw.value.value is True
                    for kw in dec.keywords
                )
                for dec in node.decorator_list
            )
            if not has_slots and not has_dc_slots:
                missing_handwritten.append(f'{rel}:{node.lineno}:{node.name}')
    # Verify WireRecord subclasses actually receive __slots__ at runtime via WireRecordType.
    assert '__slots__' in wire_context.CtxPatchAppliesReq.__dict__
    assert not missing_handwritten, (
        f'F-S05: {len(missing_handwritten)} non-exempt class(es) lack __slots__: {missing_handwritten}'
    )


def test_f_s05_ruff_perf_zero_findings() -> None:
    pkg_root = Path(horsies.__file__).resolve().parent
    perf401_hits: list[str] = []
    for rel in ('core/client_checks/bounds.py', 'core/client_checks/definition_read.py', 'core/compile.py'):
        tree = ast.parse((pkg_root / rel).read_text(encoding='utf-8'))
        for node in ast.walk(tree):
            if not isinstance(node, ast.For):
                continue
            body = node.body
            # PERF401: for ...: [if ...:] target.append(...)
            inner = body[0].body if len(body) == 1 and isinstance(body[0], ast.If) and not body[0].orelse else body
            if (
                len(inner) == 1
                and isinstance(inner[0], ast.Expr)
                and isinstance(inner[0].value, ast.Call)
                and isinstance(inner[0].value.func, ast.Attribute)
                and inner[0].value.func.attr == 'append'
            ):
                perf401_hits.append(f'{rel}:{node.lineno}')
    assert len(perf401_hits) == 0, f'F-S05: found {len(perf401_hits)} PERF401 manual list-append loop(s): {perf401_hits}'
