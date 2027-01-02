"""Exact count tests of the Python client.

Each test counts the allocations, byte copies, calls or AST hits of one path and asserts the exact number: a count is a
test, a time is not.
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
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from types import FrameType, ModuleType
from typing import ClassVar, cast

import pytest

import perennial
import perennial._app_calls as app_calls
import perennial._blocking_calls as blocking_calls
import perennial._catalog.wire_common as wire_common
import perennial._catalog.wire_context as wire_context
import perennial._context as perennial_context
import perennial._context_calls as context_calls
import perennial._core as _core
import perennial._outcome_support as outcome_support
import perennial.core.caller_tx as caller_tx
import perennial.core.codec as codec
import perennial.core.compile as compile_mod
import perennial.core.declared_members as declared_members
import perennial.core.durable as durable
import perennial.core.graph as graph_mod
import perennial.core.held_calls as held_calls
import perennial.core.lost_calls as lost_calls
import perennial.core.refusals as refusals
import perennial.core.run_limit_key as run_limit_key
import perennial.core.text_refusal as text_refusal
import perennial.core.wire_sends as wire_sends
from perennial._outcomes import Ok
from perennial._runs import ChangeToken, EncodedValue, TaskRunId
from perennial.core.bridge_dict import BridgeDict
from perennial.core.pieces import at_once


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


_SAMPLE_LIMIT = perennial.RunLimit('eff_limit', initial_max_open=4, when_full=perennial.WhenFull.REFUSE)


@perennial.task(
    'eff_sample_task',
    execution=perennial.Execution.SHARED,
    timeout=datetime.timedelta(seconds=10),
    cancel_grace=datetime.timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
    run_limit=_SAMPLE_LIMIT.per_key(field='k'),
)
async def _sample_task(attempt: perennial.AsyncAttempt, payload: _WidePayload) -> perennial.TaskResult[int]:
    _ = attempt
    return Ok(payload.f01)


@perennial.task(
    'eff_simple_task',
    execution=perennial.Execution.SHARED,
    timeout=datetime.timedelta(seconds=10),
    cancel_grace=datetime.timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _simple_task(attempt: perennial.AsyncAttempt, payload: _SamplePayload) -> perennial.TaskResult[int]:
    _ = attempt
    return Ok(payload.a)


@perennial.durable_function(
    'eff_sample_df',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.NO_DEADLINE,
    retention=perennial.Retention.days(1),
)
async def _sample_df(ctx: perennial.AsyncWorkflowContext, payload: int) -> perennial.WorkflowResult[int]:
    _ = ctx
    return Ok(payload)


_UNKEYED_LIMIT = perennial.RunLimit('eff_unkeyed_limit', initial_max_open=4, when_full=perennial.WhenFull.REFUSE)


@perennial.task(
    'eff_unkeyed_limit_task',
    execution=perennial.Execution.SHARED,
    timeout=datetime.timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
    run_limit=_UNKEYED_LIMIT,
)
async def _unkeyed_limit_task(attempt: perennial.AsyncAttempt, payload: _WidePayload) -> perennial.TaskResult[int]:
    _ = attempt
    return Ok(payload.f01)


@perennial.durable_function(
    'eff_unkeyed_limit_df',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.NO_DEADLINE,
    retention=perennial.Retention.days(1),
    run_limit=_UNKEYED_LIMIT,
)
async def _unkeyed_limit_df(ctx: perennial.AsyncWorkflowContext, payload: _WidePayload) -> perennial.WorkflowResult[int]:
    _ = ctx
    return Ok(payload.f01)


@perennial.durable_function(
    'eff_keyed_limit_df',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.NO_DEADLINE,
    retention=perennial.Retention.days(1),
    run_limit=_SAMPLE_LIMIT.per_key(field='k'),
)
async def _keyed_limit_df(ctx: perennial.AsyncWorkflowContext, payload: _WidePayload) -> perennial.WorkflowResult[int]:
    _ = ctx
    return Ok(payload.f01)


@perennial.task(
    'eff_retrying_task',
    execution=perennial.Execution.SHARED,
    timeout=datetime.timedelta(seconds=10),
    cancel_grace=datetime.timedelta(seconds=1),
    retry=perennial.Retry.fixed(max_attempts=3, delay=datetime.timedelta(seconds=1), on=()),
    retention=perennial.Retention.days(1),
)
async def _retrying_task(attempt: perennial.AsyncAttempt, payload: _SamplePayload) -> perennial.TaskResult[int]:
    _ = attempt
    return Ok(payload.a)


@perennial.database_step_task(
    'eff_db_step',
    timeout=datetime.timedelta(seconds=5),
    retry=perennial.Retry.fixed(max_attempts=3, delay=datetime.timedelta(seconds=1), on=()),
)
async def _sample_db_step(
    tx: perennial.AsyncCallerTransaction[perennial.AsyncStepConnection], payload: _SamplePayload
) -> perennial.DatabaseStepResult[int]:
    _ = tx
    return Ok(payload.a)


def _sample_origin_dict() -> BridgeDict:
    return {'kind': 'SENT_BY_CALLER'}


# ---------------------------------------------------------------------------
# Per value byte
# ---------------------------------------------------------------------------


def test_encode_as_declared_does_not_decode_back(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(declared_members.decode_typed_bytes)
    monkeypatch.setattr(declared_members, 'decode_typed_bytes', spy)
    res = declared_members.encode_as_declared(_SamplePayload(1, 'hello', [1, 2, 3]), _SamplePayload)
    assert isinstance(res, Ok)
    assert calls[0] == 0, f'encode_as_declared called decode_typed_bytes {calls[0]} time(s) for a value whose read cannot differ'


def test_task_result_encode_does_not_decode_back(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(compile_mod.decode_plan_bytes_in_pieces)
    monkeypatch.setattr(compile_mod, 'decode_plan_bytes_in_pieces', spy)
    out = at_once(
        compile_mod._task_result_in_pieces(Ok(_SamplePayload(1, 'ok', [1, 2])), _SamplePayload, codec.WalkWork(limit=1_048_576)),
        None,
    )
    assert out['kind'] == 'OK'
    assert calls[0] == 0, f'_task_result_in_pieces called decode_plan_bytes_in_pieces {calls[0]} time(s) for a value whose read cannot differ'


def test_set_encode_does_not_encode_elements_twice(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(_core.encode_user_value)
    monkeypatch.setattr(_core, 'encode_user_value', spy)
    res = declared_members.encode_as_declared(set(range(20)), set[int])
    assert isinstance(res, Ok)
    assert calls[0] <= 1, f'encoding set of 20 ints called _core.encode_user_value {calls[0]} times (expected <= 1)'


def test_nested_encoded_value_does_not_json_loads(monkeypatch: pytest.MonkeyPatch) -> None:
    raw_text = '{"x":1}'
    raw_val = EncodedValue(text=raw_text, size_bytes=len(raw_text))
    spy, calls = _count_calls(json.loads)
    monkeypatch.setattr(json, 'loads', spy)
    res = declared_members.encode_as_declared(_WithEncoded(raw=raw_val), _WithEncoded)
    assert isinstance(res, Ok)
    assert calls[0] == 0, f'encoding nested EncodedValue called json.loads {calls[0]} time(s)'


def test_wire_encoder_single_slot_zero_copy() -> None:
    payload = b'x' * 65_536
    enc = wire_common.WireEncoder()
    enc.slot(payload)
    _meta, values = enc.finish({'op': 'test'})
    assert values is payload, 'WireEncoder copied single-slot payload bytes instead of zero-copy pass-through'


def test_wire_encoder_multi_slot_at_most_one_copy() -> None:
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
        f'WireEncoder multi-slot peaked at {peak} bytes for {total} payload bytes (>= 2 full copies)'
    )


def test_decode_does_not_run_json_loads_intermediate_tree(monkeypatch: pytest.MonkeyPatch) -> None:
    enc = declared_members.encode_as_declared(_SamplePayload(1, 'hello', [1, 2, 3]), _SamplePayload)
    assert isinstance(enc, Ok)
    spy, calls = _count_calls(json.loads)
    monkeypatch.setattr(json, 'loads', spy)
    decoded = codec.decode_bytes(enc.value, _SamplePayload)
    assert isinstance(decoded, Ok)
    assert calls[0] == 0, f'decode_bytes called json.loads {calls[0]} time(s) building intermediate JSON tree'


def test_decode_caches_enum_reader_without_recomputing_native(monkeypatch: pytest.MonkeyPatch) -> None:
    enc = declared_members.encode_as_declared([_SampleEnum.ONE, _SampleEnum.TWO], list[_SampleEnum])
    assert isinstance(enc, Ok)
    assert isinstance(codec.decode_bytes(enc.value, list[_SampleEnum]), Ok)
    spy, calls = _count_calls(codec.to_json_native)
    monkeypatch.setattr(codec, 'to_json_native', spy)
    for _ in range(5):
        assert isinstance(codec.decode_bytes(enc.value, list[_SampleEnum]), Ok)
    assert calls[0] == 0, f'repeated decode of list[Enum] called to_json_native {calls[0]} times (uncached reader)'


def test_decode_nested_encoded_value_does_not_reencode_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(_core.encode_user_value)
    monkeypatch.setattr(_core, 'encode_user_value', spy)
    decoded = codec.decode_bytes(b'{"raw":{"a":1,"b":"ok"}}', _WithEncoded)
    assert isinstance(decoded, Ok)
    assert calls[0] == 0, (
        f'decode_bytes(..., _WithEncoded) called _core.encode_user_value {calls[0]} time(s) re-encoding parsed JSON'
    )


def test_reader_of_caches_list_of_record_readers(monkeypatch: pytest.MonkeyPatch) -> None:
    enc = declared_members.encode_as_declared([_SamplePayload(1, 'a', [1])], list[_SamplePayload])
    assert isinstance(enc, Ok)
    assert isinstance(codec.decode_bytes(enc.value, list[_SamplePayload]), Ok)
    spy, calls = _count_calls(codec._reader_of)
    monkeypatch.setattr(codec, '_reader_of', spy)
    for _ in range(5):
        assert isinstance(codec.decode_bytes(enc.value, list[_SamplePayload]), Ok)
    assert calls[0] <= 1, (
        f'5 decodes of list[_SamplePayload] rebuilt readers via _reader_of {calls[0]} times (expected <= 1)'
    )


def test_has_lone_surrogate_does_not_yield_per_character() -> None:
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
        f'has_lone_surrogate ran {line_events} Python line trace events for 200-char string (char-by-char loop)'
    )


# ---------------------------------------------------------------------------
# Per item / row / event / coroutine step
# ---------------------------------------------------------------------------


def test_wire_decoder_expect_slot_formats_no_paths_on_success(monkeypatch: pytest.MonkeyPatch) -> None:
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
        f'WireDecoder.expect_slot eagerly formatted {len(formatted_paths)} error path string(s) on success: {formatted_paths}'
    )


def test_normalize_rows_avoids_copy_without_datetime() -> None:
    rows = [(i, 'ok', True) for i in range(50)]
    tracemalloc.start()
    s1 = tracemalloc.take_snapshot()
    out = caller_tx._normalize_rows(rows)
    s2 = tracemalloc.take_snapshot()
    tracemalloc.stop()
    new_blocks = sum(st.count for st in s2.compare_to(s1, 'lineno') if st.count > 0)
    assert len(out) == 50
    assert out is rows or new_blocks == 0, (
        f'_normalize_rows allocated {new_blocks} new list block(s) copying 50 rows with zero datetimes'
    )


def test_psycopg_caches_dollar_translation(monkeypatch: pytest.MonkeyPatch) -> None:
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
    assert calls[0] <= 1, f'_exec_psycopg_sync ran _translate_dollar_to_psycopg {calls[0]} times for identical SQL'


def test_sqlalchemy_does_not_import_or_reparse_per_statement(monkeypatch: pytest.MonkeyPatch) -> None:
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
        f'_exec_sqlalchemy_sync called importlib.import_module("sqlalchemy") {import_calls} times across 10 statements'
    )


def test_unwrap_step_outcome_avoids_rebuilding_rows_from_lists() -> None:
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
        f'_unwrap_step_outcome allocated {new_blocks} new blocks rebuilding 50 rows from Rust'
    )


def test_runtime_graph_build_calls_no_caller_site_or_cwd(monkeypatch: pytest.MonkeyPatch) -> None:
    @perennial.graph(
        'eff_graph_sites',
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.NO_DEADLINE,
        check_inputs=(1,),
        retention=perennial.Retention.days(1),
    )
    def ten_node_graph(g: perennial.GraphBuilder, x: int) -> perennial.GraphEnd[int]:
        last = g.task('n0', _simple_task, _SamplePayload(x, 's', [1]))
        for idx in range(1, 10):
            last = g.task(f'n{idx}', _simple_task, _SamplePayload(idx, 's', [idx]), waits_for=perennial.AllOf(last))
        return g.end(output=last, completes_when=perennial.AllOf(last))

    spy_site, site_calls = _count_calls(graph_mod.caller_site)
    spy_cwd, cwd_calls = _count_calls(pathlib.Path.cwd)
    builder_fn = compile_mod._wrap_graph_builder(ten_node_graph)
    monkeypatch.setattr(graph_mod, 'caller_site', spy_site)
    monkeypatch.setattr(pathlib.Path, 'cwd', staticmethod(spy_cwd))
    res = builder_fn('eff_graph_sites', 1, b'1', _sample_origin_dict(), _sample_origin_dict())
    assert res['kind'] == 'BLUEPRINT'
    assert site_calls[0] == 0 and cwd_calls[0] == 0, (
        f'10-node runtime graph build called caller_site {site_calls[0]} times and Path.cwd() {cwd_calls[0]} times'
    )


def test_send_batch_encodes_run_limit_once(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(wire_sends._run_limit_to_send)
    monkeypatch.setattr(wire_sends, '_run_limit_to_send', spy)
    items = [perennial.SendItem(_WidePayload(k=f'k{i}')) for i in range(20)]
    built = wire_sends.build_send_batch_call(_sample_task, items)
    assert isinstance(built, tuple)
    assert calls[0] <= 1, f'20-item build_send_batch_call called _run_limit_to_send {calls[0]} times (expected <= 1)'


@pytest.mark.parametrize('calls', [app_calls, blocking_calls], ids=['async', 'blocking'])
def test_batch_queue_label_reads_the_queue_of_the_task_once(monkeypatch: pytest.MonkeyPatch, calls: ModuleType) -> None:
    """The queue label of a batch is one pass over the items; the queue of the task is read once, not once per item."""
    spy, reads = _count_calls(calls._queue_name_for_task)
    monkeypatch.setattr(calls, '_queue_name_for_task', spy)
    items = [perennial.SendItem(_SamplePayload(i, 'a', [i])) for i in range(1_000)]
    assert calls._queue_name_for_batch(_simple_task, items) == 'default'
    assert reads[0] == 1, f'the queue label of 1000 items read the queue of the task {reads[0]} times'


@pytest.mark.parametrize('calls', [app_calls, blocking_calls], ids=['async', 'blocking'])
def test_batch_queue_label_names_one_queue_or_none(calls: ModuleType) -> None:
    """One queue for all items gives its name; items of two queues give `(unknown)`; no item gives the queue of the
    task."""
    other = perennial.Queue('eff_other', priority=1)
    of_task = perennial.SendItem(_SamplePayload(1, 'a', [1]))
    of_other = perennial.SendItem(_SamplePayload(2, 'a', [2]), queue=other)
    assert calls._queue_name_for_batch(_simple_task, []) == 'default'
    assert calls._queue_name_for_batch(_simple_task, [of_other, of_other]) == 'eff_other'
    assert calls._queue_name_for_batch(_simple_task, [of_task, of_other, of_task]) == '(unknown)'
    assert calls._queue_name_for_batch(_simple_task, [of_other, of_task]) == '(unknown)'


class _StartStepsCoreCtx:
    """The origin fields that `DurableContextEngine.__init__` reads, and nothing else."""

    origin: ClassVar[BridgeDict] = _sample_origin_dict()
    root_origin: ClassVar[BridgeDict] = _sample_origin_dict()


def _count_start_steps_key_work(monkeypatch: pytest.MonkeyPatch) -> tuple[durable.DurableContextEngine, list[int], list[int]]:
    """An engine for `encode_start_steps`, with counters of the reads of the key rule and of the key encodes."""
    spy_rule, rule_reads = _count_calls(durable._step_key_rule)
    monkeypatch.setattr(durable, '_step_key_rule', spy_rule)
    spy_key, key_encodes = _count_calls(durable.limit_key_json)
    monkeypatch.setattr(durable, 'limit_key_json', spy_key)
    # SAFETY: `_StartStepsCoreCtx` provides the origin fields read by `DurableContextEngine.__init__`.
    engine = durable.DurableContextEngine(cast('_core.CoreDurableContext', _StartStepsCoreCtx()), 'eff_df')
    return engine, rule_reads, key_encodes


def test_start_steps_of_a_target_with_no_key_reads_its_key_rule_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """A target with no keyed run limit: the rule is read once for all items, and no item encodes a key."""
    engine, rule_reads, key_encodes = _count_start_steps_key_work(monkeypatch)
    items = [perennial.StepItem(_SamplePayload(i, 'a', [i])) for i in range(1_000)]
    assert len(engine.encode_start_steps(_simple_task, items, None)) == 1
    assert rule_reads[0] == 1, f'encode_start_steps read the key rule {rule_reads[0]} times for 1000 items'
    assert key_encodes[0] == 0, f'encode_start_steps encoded {key_encodes[0]} keys for a target with no key'


def test_start_steps_of_a_keyed_target_reads_its_key_rule_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """A target keyed by an input field: the rule is read once, and each item encodes the key of its own input."""
    engine, rule_reads, key_encodes = _count_start_steps_key_work(monkeypatch)
    items = [perennial.StepItem(_WidePayload(k=f'k{i}')) for i in range(1_000)]
    assert len(engine.encode_start_steps(_sample_task, items, None)) == 1
    assert rule_reads[0] == 1, f'encode_start_steps read the key rule {rule_reads[0]} times for 1000 items'
    assert key_encodes[0] == 1_000, f'encode_start_steps encoded {key_encodes[0]} keys for 1000 keyed items'


def _count_batch_run_limit_work(monkeypatch: pytest.MonkeyPatch) -> tuple[list[int], list[int]]:
    """Counters of the reads of the run limit form of a batch and of the key encodes of its items."""
    spy_form, form_reads = _count_calls(wire_sends._run_limit_form_of_any_input)
    monkeypatch.setattr(wire_sends, '_run_limit_form_of_any_input', spy_form)
    spy_key, key_encodes = _count_calls(wire_sends.limit_key_json)
    monkeypatch.setattr(wire_sends, 'limit_key_json', spy_key)
    return form_reads, key_encodes


def _wide_items(count: int) -> list[_WidePayload]:
    return [_WidePayload(k=f'k{i}') for i in range(count)]


def test_a_send_batch_with_an_unkeyed_limit_reads_its_run_limit_form_once(monkeypatch: pytest.MonkeyPatch) -> None:
    form_reads, key_encodes = _count_batch_run_limit_work(monkeypatch)
    built = wire_sends.build_send_batch_call(_unkeyed_limit_task, [perennial.SendItem(v) for v in _wide_items(1_000)])
    assert isinstance(built, tuple)
    assert (form_reads[0], key_encodes[0]) == (1, 0), f'form reads {form_reads[0]}, key encodes {key_encodes[0]}'


def test_a_send_batch_in_the_caller_with_an_unkeyed_limit_reads_its_run_limit_form_once(monkeypatch: pytest.MonkeyPatch) -> None:
    form_reads, key_encodes = _count_batch_run_limit_work(monkeypatch)
    items = [perennial.SendItem(v) for v in _wide_items(1_000)]
    assert isinstance(wire_sends.build_send_batch_in_caller_call(None, _unkeyed_limit_task, items), tuple)
    assert (form_reads[0], key_encodes[0]) == (1, 0), f'form reads {form_reads[0]}, key encodes {key_encodes[0]}'


def test_a_start_batch_with_an_unkeyed_limit_reads_its_run_limit_form_once(monkeypatch: pytest.MonkeyPatch) -> None:
    form_reads, key_encodes = _count_batch_run_limit_work(monkeypatch)
    items = [perennial.StartItem(v) for v in _wide_items(1_000)]
    assert isinstance(wire_sends.build_start_batch_call(_unkeyed_limit_df, items), tuple)
    assert (form_reads[0], key_encodes[0]) == (1, 0), f'form reads {form_reads[0]}, key encodes {key_encodes[0]}'


def test_a_start_batch_in_the_caller_with_an_unkeyed_limit_reads_its_run_limit_form_once(monkeypatch: pytest.MonkeyPatch) -> None:
    form_reads, key_encodes = _count_batch_run_limit_work(monkeypatch)
    items = [perennial.StartItem(v) for v in _wide_items(1_000)]
    assert isinstance(wire_sends.build_start_batch_in_caller_call(None, _unkeyed_limit_df, items), tuple)
    assert (form_reads[0], key_encodes[0]) == (1, 0), f'form reads {form_reads[0]}, key encodes {key_encodes[0]}'


def test_a_keyed_send_batch_reads_its_run_limit_form_once_and_encodes_each_key(monkeypatch: pytest.MonkeyPatch) -> None:
    form_reads, key_encodes = _count_batch_run_limit_work(monkeypatch)
    built = wire_sends.build_send_batch_call(_sample_task, [perennial.SendItem(v) for v in _wide_items(1_000)])
    assert isinstance(built, tuple)
    assert (form_reads[0], key_encodes[0]) == (1, 1_000), f'form reads {form_reads[0]}, key encodes {key_encodes[0]}'


def test_a_keyed_start_batch_reads_its_run_limit_form_once_and_encodes_each_key(monkeypatch: pytest.MonkeyPatch) -> None:
    form_reads, key_encodes = _count_batch_run_limit_work(monkeypatch)
    items = [perennial.StartItem(v) for v in _wide_items(1_000)]
    assert isinstance(wire_sends.build_start_batch_call(_keyed_limit_df, items), tuple)
    assert (form_reads[0], key_encodes[0]) == (1, 1_000), f'form reads {form_reads[0]}, key encodes {key_encodes[0]}'


def test_start_steps_builds_the_among_names_once(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCoreCtx:
        origin: ClassVar[BridgeDict] = _sample_origin_dict()
        root_origin: ClassVar[BridgeDict] = _sample_origin_dict()

    spy_names, among_calls = _count_calls(durable._names_of)
    monkeypatch.setattr(durable, '_names_of', spy_names)
    # SAFETY: `_FakeCoreCtx` provides the origin fields read by `DurableContextEngine.__init__`.
    engine = durable.DurableContextEngine(cast('_core.CoreDurableContext', _FakeCoreCtx()), 'eff_df')
    items = [perennial.StepItem(_SamplePayload(i, 'a', [i])) for i in range(1_005)]
    chunks = list(engine.encode_start_steps(_simple_task, items, among=(_simple_task,)))
    assert len(chunks) == 2
    assert among_calls[0] == 1, f'encode_start_steps called _names_of {among_calls[0]} times for 2 calls'


# ---------------------------------------------------------------------------
# Per call
# ---------------------------------------------------------------------------


def test_blocking_has_running_loop_raises_zero_exceptions() -> None:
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
    assert exceptions == 0, f'_has_running_loop raised {exceptions} RuntimeError exception(s) on normal blocking call'


def test_inline_step_does_not_call_stored_step_options_per_call(monkeypatch: pytest.MonkeyPatch) -> None:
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
        f'10 encode_run_inline_step calls invoked _core.stored_step_options {calls[0]} times (expected <= 1)'
    )


def test_database_step_does_not_call_stored_step_options_per_call(monkeypatch: pytest.MonkeyPatch) -> None:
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
        f'10 encode_run_database_step calls invoked _core.stored_step_options {calls[0]} times (expected <= 1)'
    )


@dataclass
class _ReadCountedPayload:
    """A dataclass input that counts each read of one of its fields."""

    k: str
    a: int = 0
    b: int = 0
    c: int = 0

    def __getattribute__(self, name: str) -> object:
        if name in ('k', 'a', 'b', 'c'):
            _FIELD_READS[name] = _FIELD_READS.get(name, 0) + 1
        return object.__getattribute__(self, name)


_FIELD_READS: dict[str, int] = {}


def test_run_limit_key_does_not_copy_all_input_fields() -> None:
    payload = _ReadCountedPayload(k='tenant-1')
    _FIELD_READS.clear()
    res = run_limit_key.limit_key_json(_SAMPLE_LIMIT.per_key(field='k'), payload, 'test')
    assert isinstance(res, Ok)
    assert _FIELD_READS == {'k': 1}, f'limit_key_json read the fields {_FIELD_READS} of the input; only the key field is due'


def test_run_limit_key_encoded_value_does_not_json_loads_full_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    raw_text = '{"k":"tenant-1","big":[1,2,3,4,5,6,7,8,9,10]}'
    raw = EncodedValue(text=raw_text, size_bytes=len(raw_text))
    spy, calls = _count_calls(json.loads)
    monkeypatch.setattr(json, 'loads', spy)
    res = run_limit_key.limit_key_json(_SAMPLE_LIMIT.per_key(field='k'), raw, 'test')
    assert isinstance(res, Ok)
    assert calls[0] == 0, f'limit_key_json on EncodedValue called json.loads {calls[0]} time(s) on full payload'


@pytest.mark.asyncio
async def test_durable_finish_allocates_no_lambda_closure(monkeypatch: pytest.MonkeyPatch) -> None:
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
        await engine._call_async(meta, values, wire_context.decode_ctx_patch_applies_answer, call=perennial.CallName.START)
    assert reading_calls[0] == 0, (
        f'DurableContextEngine._finish allocated {reading_calls[0]} lambda closure(s) across 3 calls'
    )


def test_change_wait_reads_change_token_at_most_once(monkeypatch: pytest.MonkeyPatch) -> None:
    run_uuid = uuid.UUID(int=1)
    token_text = _core.format_state_change_token(run_uuid, 5)
    parsed = ChangeToken.parse(token_text)
    assert isinstance(parsed, Ok)
    spy, calls = _count_calls(_core.read_change_token)
    monkeypatch.setattr(_core, 'read_change_token', spy)
    wf_ref = _sample_df.ref(perennial.WorkflowRunId._from_uuid(run_uuid))
    member = perennial.ChangeOf.state(wf_ref, after=parsed.value)
    _encoded = durable.encode_wait_all_member(member)
    assert isinstance(member, perennial_context._ChangeMember)
    durable._seen_before(member)
    assert calls[0] <= 1, (
        f'change wait called _core.read_change_token {calls[0]} times on an already-parsed ChangeToken'
    )


def test_record_return_type_caches_type_hints(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(typing.get_type_hints)

    def compute() -> int:
        return 1

    monkeypatch.setattr(typing, 'get_type_hints', spy)
    for _ in range(5):
        assert context_calls._record_return_type(compute) is int
    assert calls[0] <= 1, f'_record_return_type called typing.get_type_hints {calls[0]} times for the same function'


def test_record_return_type_keeps_no_answer_of_a_failed_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """A return type whose name is not defined yet reads as `object`, and the next record reads it again: once the name
    is defined, the record gets the type, and that found type is kept."""
    spy, calls = _count_calls(typing.get_type_hints)
    monkeypatch.setattr(typing, 'get_type_hints', spy)
    # SAFETY: the globals mapping of `exec` holds names of any type; Python types it as a mapping from str to any value.
    namespace: dict[str, typing.Any] = {}
    exec("def compute() -> 'Later':\n    return Later()\n", namespace)  # noqa: S102
    compute = namespace['compute']
    assert context_calls._record_return_type(compute) is object

    class Later:
        """The return type that the record function names before the name is defined."""

    namespace['Later'] = Later
    assert context_calls._record_return_type(compute) is Later
    assert context_calls._record_return_type(compute) is Later
    assert calls[0] == 2, f'expected a failed read, then a found type that is kept; typing.get_type_hints ran {calls[0]} times'


def test_value_codec_context_avoids_task_run_id_parse_ffi(monkeypatch: pytest.MonkeyPatch) -> None:
    tid = TaskRunId._from_uuid(uuid.UUID(int=99))
    spy, calls = _count_calls(_core.parse_task_run_id)
    monkeypatch.setattr(_core, 'parse_task_run_id', spy)

    class _NoopCodec:
        def encode(self, data: bytes, context: perennial.CodecContext) -> bytes:
            _ = context
            return data

        def decode(self, data: bytes, context: perennial.CodecContext) -> bytes:
            _ = context
            return data

    adapter = codec.ValueCodecBridgeAdapter(_NoopCodec())
    ctx = adapter._build_context({'role': 'INPUT', 'root_kind': 'TASK_RUN', 'root_bytes': tid._uuid.bytes})
    assert ctx.root == tid
    assert calls[0] == 0, f'ValueCodecBridgeAdapter._build_context called _core.parse_task_run_id FFI {calls[0]} time(s) per value'


# ---------------------------------------------------------------------------
# Per attempt / wake-up / startup / cold path
# ---------------------------------------------------------------------------


def test_async_attempt_init_does_not_decode_origins_eagerly(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCoreAttempt:
        task_run_id: ClassVar[str] = str(uuid.UUID(int=1))
        worker_id: ClassVar[int] = 1
        origin: ClassVar[BridgeDict] = _sample_origin_dict()
        root_origin: ClassVar[BridgeDict] = _sample_origin_dict()

    spy, calls = _count_calls(context_calls.decode_origin_dict)
    monkeypatch.setattr(context_calls, 'decode_origin_dict', spy)
    # SAFETY: `_FakeCoreAttempt` provides the attributes read by `AsyncAttempt.__init__`.
    _attempt = context_calls.AsyncAttempt(cast('_core.CoreAttempt', _FakeCoreAttempt()))
    assert calls[0] == 0, f'AsyncAttempt.__init__ eagerly called decode_origin_dict {calls[0]} time(s)'


def test_async_attempt_init_avoids_eager_writer_lock_and_app(monkeypatch: pytest.MonkeyPatch) -> None:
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
        f'AsyncAttempt.__init__ eagerly allocated {lock_calls[0]} asyncio.Lock and {app_inits[0]} AsyncNoWaitApp'
    )


def test_durable_engine_init_does_not_decode_origins_eagerly(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCoreCtx:
        origin: ClassVar[BridgeDict] = _sample_origin_dict()
        root_origin: ClassVar[BridgeDict] = _sample_origin_dict()

    spy, calls = _count_calls(durable.decode_origin_dict)
    monkeypatch.setattr(durable, 'decode_origin_dict', spy)
    # SAFETY: `_FakeCoreCtx` provides the origin attributes read by `DurableContextEngine.__init__`.
    _engine = durable.DurableContextEngine(cast('_core.CoreDurableContext', _FakeCoreCtx()), 'eff_df')
    assert calls[0] == 0, f'DurableContextEngine.__init__ eagerly called decode_origin_dict {calls[0]} time(s)'


def test_judge_body_end_allocates_no_lists_when_ledger_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    ledger = outcome_support.LookedAtLedger()
    spy_answers, answers_calls = _count_calls(outcome_support._answers_of_the_body)
    monkeypatch.setattr(outcome_support, '_answers_of_the_body', spy_answers)
    end = outcome_support.judge_body_end(Ok(1), ledger)
    assert isinstance(end, outcome_support.BodyEndClean)
    assert answers_calls[0] == 0, (
        f'judge_body_end called _answers_of_the_body ({answers_calls[0]}x) and built open lists on an empty ledger'
    )


def test_track_if_failed_avoids_getattr_on_normal_outcome() -> None:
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
        f'track_if_failed probed getattr(value, "answer") {lookups} time(s) on a normal non-First outcome'
    )


def test_two_tasks_on_one_capped_queue_give_one_queue_declaration() -> None:
    capped = perennial.Queue('eff_capped', priority=10, cap=perennial.Cap.at_most(4))

    @perennial.task('eff_capped_a', execution=perennial.Execution.SHARED, timeout=datetime.timedelta(seconds=10), queue=capped)
    async def capped_a(attempt: perennial.AsyncAttempt, payload: int) -> perennial.TaskResult[int]:
        _ = attempt
        return Ok(payload)

    @perennial.task('eff_capped_b', execution=perennial.Execution.SHARED, timeout=datetime.timedelta(seconds=10), queue=capped)
    async def capped_b(attempt: perennial.AsyncAttempt, payload: int) -> perennial.TaskResult[int]:
        _ = attempt
        return Ok(payload)

    declarations = compile_mod._queue_declarations(perennial.Definitions(tasks=(capped_a, capped_b)))
    assert [declaration['name'] for declaration in declarations] == ['eff_capped']
    assert declarations[0]['cap'] == {'limit': 4, 'stripes': None}


def test_create_compiles_config_and_parses_durable_ast_once(monkeypatch: pytest.MonkeyPatch) -> None:
    spy_cfg, config_calls = _count_calls(compile_mod.compile_client_config)
    spy_parse, ast_calls = _count_calls(ast.parse)

    # SAFETY: stub for `_core.CoreClient.create` returning a sentinel handle without opening connections.
    def fake_create(_inputs: BridgeDict) -> tuple[object, None]:
        return (object(), None)

    monkeypatch.setattr(compile_mod, 'compile_client_config', spy_cfg)
    monkeypatch.setattr(ast, 'parse', spy_parse)
    monkeypatch.setattr(_core.CoreClient, 'create', staticmethod(fake_create))
    defs = perennial.Definitions(workflows=(_sample_df,))
    out = perennial.AsyncPerennial.create(
        defs,
        database=perennial.Database(url='postgresql://postgres@127.0.0.1:55433/postgres'),
    )
    assert isinstance(out, Ok)
    assert config_calls[0] <= 1 and ast_calls[0] <= 1, (
        f'AsyncPerennial.create ran compile_client_config {config_calls[0]} times and ast.parse {ast_calls[0]} times for 1 durable function'
    )


def test_with_give_up_after_computes_segment_limits_once(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeCore:
        def with_give_up_after(self, micros: int) -> _FakeCore:
            _ = micros
            return self

    defs = perennial.Definitions(workflows=(_sample_df,))
    app = app_calls.AsyncPerennial(
        # SAFETY: `_FakeCore` implements `with_give_up_after` used by `AsyncPerennial.with_give_up_after`.
        cast('_core.CoreClient', _FakeCore()),
        defs,
        perennial.Database(url='postgresql://postgres@127.0.0.1:55433/postgres'),
        None,
        None,
    )
    spy, calls = _count_calls(app_calls._workflow_segment_limits)
    monkeypatch.setattr(app_calls, '_workflow_segment_limits', spy)
    _cloned = app.with_give_up_after(datetime.timedelta(seconds=2))
    assert calls[0] <= 1, f'with_give_up_after called _workflow_segment_limits {calls[0]} times (expected <= 1)'


def test_parse_lost_call_makes_one_ffi_call(monkeypatch: pytest.MonkeyPatch) -> None:
    ffi_calls = 0

    def spy_parse(text: str) -> tuple[str, str, BridgeDict]:
        nonlocal ffi_calls
        _ = text
        ffi_calls += 1
        return 'TASK_SEND', 'UNKEYED', {'kind': 'TASK', 'task_name': 'eff_simple_task', 'runs': [uuid.UUID(int=1)]}

    monkeypatch.setattr(_core, 'lost_call_parse', spy_parse)
    res = lost_calls._read_text('lc_fake')
    assert isinstance(res, lost_calls._LostCallFacts)
    assert ffi_calls == 1, f'lost_calls._read_text made {ffi_calls} FFI calls for one text'
    assert not hasattr(_core, 'lost_call_subtag')
    assert not hasattr(_core, 'lost_call_key')
    assert not hasattr(_core, 'lost_call_runs')


def test_held_calls_uses_no_regex_per_call(monkeypatch: pytest.MonkeyPatch) -> None:
    spy, calls = _count_calls(re.sub)

    class _FakeVerbTaskSend:
        pass

    monkeypatch.setattr(re, 'sub', spy)
    verb = held_calls._verb_of_wire(_FakeVerbTaskSend(), 'test')
    assert verb is held_calls.HeldVerb.TASK_SEND
    assert calls[0] == 0, f'held_calls._verb_of_wire ran re.sub {calls[0]} time(s) per call'


def test_refusal_code_lookup_does_not_scan_enums(monkeypatch: pytest.MonkeyPatch) -> None:
    target_code = list(perennial.InvalidCallCode)[-1]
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
        f'refusals._refusal_code linearly scanned {iterations} enum members instead of O(1) dict lookup'
    )


def test_all_non_exempt_classes_have_slots() -> None:
    pkg_root = Path(perennial.__file__).resolve().parent
    exempt_bases = {
        'Enum',
        'StrEnum',
        'IntEnum',
        'Flag',
        'IntFlag',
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
        f'{len(missing_handwritten)} non-exempt class(es) lack __slots__: {missing_handwritten}'
    )


def test_ruff_perf_zero_findings() -> None:
    pkg_root = Path(perennial.__file__).resolve().parent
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
    assert len(perf401_hits) == 0, f'found {len(perf401_hits)} PERF401 manual list-append loop(s): {perf401_hits}'
