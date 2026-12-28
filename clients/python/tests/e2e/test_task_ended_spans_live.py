# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live-worker tests of the spans that a worker makes for attempts that it ended (OTLP/HTTP protobuf, read by hand)."""

from __future__ import annotations

import asyncio
import http.server
import pathlib
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Never

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider

import perennial
from tests.e2e import task_behaviour_apps as apps
from tests.e2e.test_six_programs_live_worker import (
    _producer,
    _running_worker,
    _start_ready,
    _wait_for_live_worker,
)
from tests.e2e.test_task_processes_live import _end, _failure_code, _locator, _sent


@dataclass
class SpanFacts:
    trace_id: str
    name: str
    parent_span_id: str
    attributes: dict[str, str | int]
    status_code: int


def _varint(data: bytes, at: int) -> tuple[int, int]:
    shift, value = 0, 0
    while True:
        byte = data[at]
        at += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, at
        shift += 7


def _fields(data: bytes) -> list[tuple[int, int, Any]]:
    """The (field number, wire type, value) triples of one protobuf message."""
    at, found = 0, []
    while at < len(data):
        key, at = _varint(data, at)
        number, wire = key >> 3, key & 7
        if wire == 0:
            value, at = _varint(data, at)
        elif wire == 2:
            length, at = _varint(data, at)
            value, at = data[at : at + length], at + length
        elif wire == 1:
            value, at = data[at : at + 8], at + 8
        elif wire == 5:
            value, at = data[at : at + 4], at + 4
        else:
            raise AssertionError(f'wire type {wire}')
        found.append((number, wire, value))
    return found


def _attribute(entry: bytes) -> tuple[str, str | int]:
    key, value = '', ''
    for number, _, content in _fields(entry):
        if number == 1:
            key = content.decode()
        if number == 2:
            for vnumber, _, vcontent in _fields(content):
                value = vcontent.decode() if vnumber == 1 else vcontent
    return key, value


def spans_of(body: bytes) -> list[SpanFacts]:
    spans: list[SpanFacts] = []
    for number, _, resource in _fields(body):
        if number != 1:
            continue
        for rnumber, _, scope in _fields(resource):
            if rnumber != 2:
                continue
            for snumber, _, span in _fields(scope):
                if snumber != 2:
                    continue
                facts = SpanFacts('', '', '', {}, 0)
                for fnumber, _, content in _fields(span):
                    match fnumber:
                        case 1:
                            facts.trace_id = content.hex()
                        case 4:
                            facts.parent_span_id = content.hex()
                        case 5:
                            facts.name = content.decode()
                        case 9:
                            key, value = _attribute(content)
                            facts.attributes[key] = value
                        case 15:
                            facts.status_code = next((c for n, _, c in _fields(content) if n == 3), 0)
                        case _:  # kein-slop: ignore[no-silent-wildcard-case] -- the protobuf span has fields that the test does not read: they are skipped
                            pass
                spans.append(facts)
    return spans


@dataclass
class Collector:
    bodies: list[bytes] = field(default_factory=list[bytes])

    def spans(self) -> list[SpanFacts]:
        return [span for body in list(self.bodies) for span in spans_of(body)]


def _start_collector() -> tuple[http.server.ThreadingHTTPServer, Collector]:
    collector = Collector()

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802 - the name the server calls
            length = int(self.headers.get('Content-Length', '0'))
            collector.bodies.append(self.rfile.read(length))
            self.send_response(200)
            self.send_header('Content-Type', 'application/x-protobuf')
            self.send_header('Content-Length', '0')
            self.end_headers()

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, collector


async def _spans_named(collector: Collector, task_name: str, *, wait_s: float = 12.0) -> list[SpanFacts]:
    deadline = time.monotonic() + wait_s
    while time.monotonic() < deadline:
        found = [s for s in collector.spans() if s.attributes.get('perennial.task.name') == task_name]
        if found:
            await asyncio.sleep(3.0)  # a second span for the same attempt would arrive within the flush interval
            return [s for s in collector.spans() if s.attributes.get('perennial.task.name') == task_name]
        await asyncio.sleep(0.2)
    raise AssertionError(f'no span for {task_name}: {len(collector.bodies)} POST bodies, spans={collector.spans()}')


async def _spans_of_each(collector: Collector, task_names: tuple[str, ...], *, wait_s: float = 20.0) -> dict[str, list[SpanFacts]]:
    """The spans of each task name, once every name has one and a late second span for the same attempt had time to come."""
    deadline = time.monotonic() + wait_s
    while time.monotonic() < deadline:
        seen = {span.attributes.get('perennial.task.name') for span in collector.spans()}
        if all(name in seen for name in task_names):
            await asyncio.sleep(3.0)
            break
        await asyncio.sleep(0.2)
    spans = collector.spans()
    return {name: [s for s in spans if s.attributes.get('perennial.task.name') == name] for name in task_names}


def _tracer() -> trace.Tracer:
    provider = TracerProvider()
    return provider.get_tracer('perennial-test')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_an_isolated_task_killed_at_its_timeout_gets_one_worker_made_span_in_the_trace_of_its_send(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    server, collector = _start_collector()
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                with _tracer().start_as_current_span('test-send') as sending:
                    run = await _sent(app, apps.hold_isolated_timeout_1s, apps.Hold(seconds=60, path=str(tmp_path / 'p')))
                    sent_trace = f'{sending.get_span_context().trace_id:032x}'
                out = await _end(app, run)
                spans = await _spans_named(collector, 'lv_hold_isolated')
    finally:
        server.shutdown()
    # guarantee: O5
    assert _failure_code(out) is perennial.BuiltInCode.TASK_TIMEOUT
    assert len(spans) == 1, spans
    span = spans[0]
    assert span.attributes['error.type'] == 'TASK_TIMEOUT'
    assert span.attributes['perennial.attempt'] == 1
    assert span.trace_id == sent_trace
    assert span.status_code == 2  # STATUS_CODE_ERROR


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_workflow_task_killed_at_its_timeout_gets_one_span_that_names_its_node_and_root_run(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    server, collector = _start_collector()
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                with _tracer().start_as_current_span('test-start'):
                    started = await _start_ready(app, apps.timeout_graph, apps.Hold(seconds=60, path=str(tmp_path / 'p')))
                    assert isinstance(started, perennial.Started), started
                await _end(app, started.run)
                spans = await _spans_named(collector, 'lv_hold_isolated')
    finally:
        server.shutdown()
    assert len(spans) == 1, spans
    span = spans[0]
    assert span.attributes['error.type'] == 'TASK_TIMEOUT'
    assert span.attributes['perennial.step.seq'] == 1, span.attributes
    assert 'perennial.workflow.node_index' not in span.attributes, span.attributes
    assert span.attributes['perennial.workflow.root_id'] == started.run.id.to_text(), span.attributes


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_graph_node_span_is_in_the_trace_of_the_start_of_its_graph(db_url: str) -> None:
    server, collector = _start_collector()
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                with _tracer().start_as_current_span('test-start') as starting:
                    started = await _start_ready(app, apps.chain_graph, 1)
                    assert isinstance(started, perennial.Started), started
                    start_trace = f'{starting.get_span_context().trace_id:032x}'
                await _end(app, started.run)
                spans = await _spans_of_each(collector, _CHAIN_NODES)
    finally:
        server.shutdown()
    for name, found in spans.items():
        assert found[0].trace_id == start_trace, name


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_send_with_a_carrier_over_the_bound_goes_on_with_no_trace_and_the_worker_runs_it(db_url: str) -> None:
    from opentelemetry.context.context import Context
    from opentelemetry.propagate import get_global_textmap, set_global_textmap
    from opentelemetry.propagators.textmap import (
        CarrierT,
        Getter,
        Setter,
        TextMapPropagator,
        default_getter,
        default_setter,
    )

    class _HugePropagator(TextMapPropagator):
        def inject(
            self, carrier: CarrierT, context: Context | None = None, setter: Setter[CarrierT] = default_setter
        ) -> None:
            setter.set(carrier, 'traceparent', 'x' * 5_000)

        def extract(
            self, carrier: CarrierT, context: Context | None = None, getter: Getter[CarrierT] = default_getter
        ) -> Context:
            return context if context is not None else Context()

        @property
        def fields(self) -> set[str]:
            return {'traceparent'}

    server, _collector = _start_collector()
    original = get_global_textmap()
    set_global_textmap(_HugePropagator())
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                with _tracer().start_as_current_span('test-send'):
                    sent = await app.send(apps.async_value, 7)
                assert isinstance(sent, perennial.Sent), sent
                ended = await _end(app, sent.run)
                state = await app.state(sent.run)
    finally:
        server.shutdown()
        set_global_textmap(original)
    assert isinstance(ended, perennial.Completed), ended
    assert ended.value == 7
    assert isinstance(state, perennial.Found), state
    assert state.value.trace_id is None


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_shared_task_that_its_child_ended_at_its_deadline_has_one_span_with_its_timeout(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    server, collector = _start_collector()
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                run = await _sent(app, apps.shared_timeout_2s, apps.Hold(seconds=60, path=str(tmp_path / 'p')))
                out = await _end(app, run)
                spans = await _spans_named(collector, 'lv_shared_timeout_2s')
    finally:
        server.shutdown()
    assert _failure_code(out) is perennial.BuiltInCode.TASK_TIMEOUT
    assert len(spans) == 1, spans
    assert spans[0].attributes['error.type'] == 'TASK_TIMEOUT'
    assert spans[0].attributes['perennial.execution'] in {'SHARED_ASYNC', 'shared_async'}
    assert spans[0].attributes['perennial.attempt.end'] == 'timed_out'
    assert spans[0].status_code == 2  # STATUS_CODE_ERROR


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('task', 'task_name', 'execution'),
    [
        pytest.param(apps.report_pid, 'lv_pid', 'ISOLATED', id='isolated'),
        pytest.param(apps.async_value, 'lv_async_value', 'SHARED_ASYNC', id='shared_async'),
        pytest.param(apps.thread_value, 'lv_thread_value', 'SHARED_THREAD', id='shared_thread'),
    ],
)
async def test_a_task_that_its_child_completed_has_one_span_in_the_trace_of_its_send(
    db_url: str, task: perennial.Task[int, int, Never], task_name: str, execution: str
) -> None:
    server, collector = _start_collector()
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                with _tracer().start_as_current_span('test-send') as sending:
                    run = await _sent(app, task, 7)
                    sent_context = sending.get_span_context()
                out = await _end(app, run)
                spans = await _spans_named(collector, task_name)
    finally:
        server.shutdown()
    assert isinstance(out, perennial.Completed), out
    assert len(spans) == 1, spans
    span = spans[0]
    assert span.trace_id == f'{sent_context.trace_id:032x}'
    assert span.parent_span_id == f'{sent_context.span_id:016x}'
    assert span.attributes['perennial.attempt'] == 1
    assert span.attributes['perennial.execution'] == execution
    assert span.attributes['perennial.attempt.end'] == 'returned'
    assert 'error.type' not in span.attributes
    assert 'perennial.workflow.id' not in span.attributes
    assert span.status_code == 0  # STATUS_CODE_UNSET


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('task', 'task_name', 'argument', 'error_type', 'ended_as'),
    [
        pytest.param(apps.declared_failure, 'lv_declared_failure', 'no good', 'LV_DECLARED_FAILURE', apps.DeclaredFailure, id='declared_error_isolated'),
        pytest.param(apps.raises_unhandled, 'lv_raises_unhandled', 3, 'UNHANDLED_EXCEPTION', perennial.NotCompleted, id='raised_shared_async'),
    ],
)
async def test_a_task_that_its_child_failed_has_one_span_with_its_error_code(
    db_url: str, task: Any, task_name: str, argument: object, error_type: str, ended_as: type[Any]  # SAFETY: `argument` is the input of the task, of any type, and `ended_as` is the outcome class of the case
) -> None:
    server, collector = _start_collector()
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                with _tracer().start_as_current_span('test-send') as sending:
                    run = await _sent(app, task, argument)
                    sent_trace = f'{sending.get_span_context().trace_id:032x}'
                out = await _end(app, run)
                spans = await _spans_named(collector, task_name)
    finally:
        server.shutdown()
    assert isinstance(out, ended_as), out
    assert len(spans) == 1, spans
    span = spans[0]
    assert span.trace_id == sent_trace
    assert span.attributes['perennial.attempt.end'] == 'failed'
    assert span.attributes['error.type'] == error_type
    assert span.status_code == 2  # STATUS_CODE_ERROR


_CHAIN_NODES = ('lv_def_step', 'lv_async_step', 'lv_def_last_step')


def _assert_chain_spans_name_their_nodes(
    spans: dict[str, list[SpanFacts]], *, workflow_id: str, root_id: str
) -> None:
    """One span per node, in the three modes; each names the workflow run, its own node and the root run."""
    step_numbers: list[int] = []
    for name, found in spans.items():
        assert len(found) == 1, (name, found)
        attributes = found[0].attributes
        assert attributes['perennial.workflow.id'] == workflow_id, (name, attributes)
        assert attributes['perennial.workflow.root_id'] == root_id, (name, attributes)
        assert attributes['perennial.attempt.end'] == 'returned', (name, attributes)
        step_number = attributes['perennial.step.seq']
        assert isinstance(step_number, int), (name, attributes)
        assert 'perennial.workflow.node_index' not in attributes, (name, attributes)
        step_numbers.append(step_number)
    assert step_numbers == [1, 2, 3], step_numbers
    assert [spans[name][0].attributes['perennial.execution'] for name in _CHAIN_NODES] == [
        'SHARED_THREAD',
        'ISOLATED',
        'SHARED_THREAD',
    ]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_each_node_of_a_graph_that_its_children_completed_has_a_span_that_names_its_node_and_root_run(
    db_url: str,
) -> None:
    server, collector = _start_collector()
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                started = await _start_ready(app, apps.chain_graph, 1)
                assert isinstance(started, perennial.Started), started
                out = await _end(app, started.run)
                spans = await _spans_of_each(collector, _CHAIN_NODES)
    finally:
        server.shutdown()
    assert isinstance(out, perennial.Completed), out
    run_id = started.run.id.to_text()
    _assert_chain_spans_name_their_nodes(spans, workflow_id=run_id, root_id=run_id)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_each_node_of_a_graph_that_a_durable_body_ran_as_a_child_names_the_graph_run_and_the_root_run(
    db_url: str,
) -> None:
    server, collector = _start_collector()
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                started = await _start_ready(app, apps.graph_under_durable, 1)
                assert isinstance(started, perennial.Started), started
                out = await _end(app, started.run)
                spans = await _spans_of_each(collector, _CHAIN_NODES)
    finally:
        server.shutdown()
    assert isinstance(out, perennial.Completed), out
    root_id = started.run.id.to_text()
    workflow_ids = {found[0].attributes['perennial.workflow.id'] for found in spans.values()}
    assert len(workflow_ids) == 1, workflow_ids
    (graph_id,) = workflow_ids
    assert graph_id != root_id  # the graph is a child run: its nodes name it, and the durable run as the root
    _assert_chain_spans_name_their_nodes(spans, workflow_id=str(graph_id), root_id=root_id)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_send_and_a_start_made_by_a_durable_body_continue_the_trace_of_the_body(db_url: str) -> None:
    server, collector = _start_collector()
    body_trace_id = f'{uuid.uuid4().int:032x}'
    try:
        endpoint = f'http://127.0.0.1:{server.server_address[1]}/v1/traces'
        async with _running_worker(_locator('live_spans_app'), db_url, extra_env={'PERENNIAL_OTLP_ENDPOINT': endpoint}):
            async with _producer(apps.LIVE_DEFS, db_url) as app:
                await _wait_for_live_worker(app)
                started = await _start_ready(app, apps.trace_parent, apps.Traced(trace_id=body_trace_id, value=5))
                assert isinstance(started, perennial.Started), started
                out = await _end(app, started.run)
                spans = await _spans_of_each(collector, ('lv_async_value',))
                assert isinstance(out, perennial.Completed), out
                child_id = perennial.WorkflowRunId.parse(out.value)
                assert isinstance(child_id, perennial.Ok), child_id
                child_state = await app.state(perennial.DurableRunRef.of_id(child_id.value))
    finally:
        server.shutdown()
    sent_spans = spans['lv_async_value']
    assert len(sent_spans) == 1, sent_spans
    assert sent_spans[0].trace_id == body_trace_id
    assert sent_spans[0].parent_span_id == f'{apps.BODY_SPAN_ID:016x}'
    assert isinstance(child_state, perennial.Found), child_state
    assert child_state.value.trace_id is not None
    assert uuid.UUID(child_state.value.trace_id).int == int(body_trace_id, 16)
