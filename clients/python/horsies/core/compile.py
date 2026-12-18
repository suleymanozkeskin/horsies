"""Compiles Definitions and Client config into dicts for `horsies._core`."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import dataclasses
import inspect
import json
import os
import sys
from collections.abc import Callable, Mapping
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final, cast

import horsies._core as _core
from horsies._outcome_support import (
    BodyEndClean,
    FailedOutcomeReturned,
    LookedAtLedger,
    UnhandledFailedOutcome,
    UnhandledMaybeOutcome,
    begin_ledger,
    end_ledger,
    judge_body_end,
)
from horsies._reasons import BuiltInCode, CallName, CheckProblemCode, HorsiesDefect
from horsies._outcomes import Err, Ok
from horsies.core.caller_tx import AsyncStepConnection, BlockingStepConnection
from horsies.core.client_checks import HOST_FINDING_CODES, HostSubject, run_client_checks
from horsies.core.client_checks.bounds import config_bound_problems, definition_bounds
from horsies.core.client_checks.durable_scan import UNREADABLE_BODY, UNRESOLVED_CHILD, UNRESOLVED_STEP
from horsies.core.codec_failures import DecodeFailure
from horsies.core.exception_text import exception_end_text
from horsies.core.codec import (
    SIGNAL_BUFFER_LIMIT_ATTR,
    ValueCodecBridgeAdapter,
    decode_bytes,
    encode_value,
    extract_declared_error_payload,
)
from horsies.core.retry_wire import retry_dict, retry_entry_code, td_us
from horsies.core.worker.child_entry import child_launch_arguments
from horsies.core.worker.rerun_entry import read_worker_entry
from horsies.core.durable import _declared_signal_name, workflow_hook_version, wrap_async_durable_body, wrap_blocking_durable_body
from horsies.core.graph import GraphBuildState
from horsies.core.wire_fields import required_field

if TYPE_CHECKING:
    from horsies._app import (
        AppDatabase,
        Cluster,
        ConfigProblem,
        Database,
        InvalidConfig,
        Scheduler,
        Telemetry,
        ValueCodec,
        Worker,
    )
    from horsies._definitions import (
        AnyTask,
        AnyWorkflow,
        DatabaseStepTask,
        Definitions,
        EndHook,
        Graph,
        KeyedRunLimit,
        Retention,
        Retry,
        RunLimit,
        Schedule,
        Task,
        WorkflowDefinition,
    )


def _td_days(td: timedelta) -> int:
    return int(td.total_seconds() // 86_400)


def _retention_dict(ret: Retention) -> dict[str, object]:
    if ret._days is None:
        return {'kind': 'FOREVER'}
    return {'kind': 'PERIOD', 'days': ret._days}


def _retry_check_entries(retry: Retry | None) -> list[dict[str, str]] | None:
    if retry is None or retry._kind == 'NONE':
        return None
    return [
        {'kind': 'BUILT_IN' if isinstance(item, BuiltInCode) else 'DECLARED', 'code': retry_entry_code(item)}
        for item in retry._on
    ]


def _run_limit_binding(rl: RunLimit | KeyedRunLimit | None) -> dict[str, str] | None:
    from horsies._definitions import RunLimit

    if rl is None:
        return None
    if isinstance(rl, RunLimit):
        return {'limit_name': rl._name, 'scope': 'WHOLE_LIMIT'}
    return {'limit_name': rl._limit._name, 'scope': rl._scope}


def _hook_target_dict(hook: EndHook) -> dict[str, object]:
    if hook._kind == 'TASK':
        return {
            'kind': 'TASK',
            'task_name': hook._target.name,
            'deadline_us': None if hook._deadline is None else td_us(hook._deadline),
        }
    return {
        'kind': 'WORKFLOW_VERSION',
        'workflow_name': hook._target.name,
        'version': workflow_hook_version(hook),
    }


def _wait_target_dict(defn: AnyTask | AnyWorkflow) -> dict[str, str]:
    from horsies._definitions import AnyWorkflow

    if isinstance(defn, AnyWorkflow):
        return {'kind': 'WORKFLOW', 'name': defn.name}
    return {'kind': 'TASK', 'name': defn.name}


def _compile_cluster_settings(cluster: Cluster | None) -> dict[str, object]:
    from horsies._app import Cluster

    c = cluster if cluster is not None else Cluster()
    cap_dict = None if c._cluster_cap._limit is None else {'limit': c._cluster_cap._limit, 'stripes': None}
    return {
        'stored_value_limit': c._stored_value_limit_bytes,
        'cluster_cap': cap_dict,
        'worker_snapshot_days': _td_days(c._worker_snapshots),
        'incident_record_days': _td_days(c._incident_records),
        'request_record_days': _td_days(c._repeat_records),
        'batches_at_once': c._batches_at_once,
        'lock_entries_for_other_apps': c._lock_entries_for_other_apps,
    }


def _collect_queues(definitions: Definitions) -> list[dict[str, object]]:
    from horsies._definitions import Task

    seen: dict[str, dict[str, object]] = {}
    for t in definitions._tasks:
        if isinstance(t, Task):
            q = t._execution.queue
            if q.name not in seen:
                seen[q.name] = {'name': q.name, 'priority': q._priority, 'cap': q._cap._limit}
    for wf in definitions._workflows:
        wf_impl = cast('WorkflowDefinition', wf)
        q = wf_impl._execution.queue
        if q.name not in seen:
            seen[q.name] = {'name': q.name, 'priority': q._priority, 'cap': q._cap._limit}
    return list(seen.values())


def _collect_queue_declarations(definitions: Definitions) -> list[dict[str, object]]:
    return [
        {
            'name': q['name'],
            'priority': q['priority'],
            'permit_limit': q['cap'],
            'stripe_count': None,
        }
        for q in _collect_queues(definitions)
    ]


def compile_app_definitions(
    definitions: Definitions,
    *,
    cluster: Cluster | None = None,
) -> tuple[dict[str, object], list[dict[str, object]]]:
    """Compile `Definitions` into `(app_definitions_dict, task_checks_list)` for core."""
    from horsies._definitions import DatabaseStepTask, DurableFunction, RunLimit, Task, retention_of

    ret_seen: set[tuple[str, str, int | None]] = set()
    retention_classes: list[dict[str, object]] = []
    error_codes_seen: set[str] = set()
    run_limits_seen: dict[str, dict[str, object]] = {}
    tasks_list: list[dict[str, object]] = []
    task_checks: list[dict[str, object]] = []
    workflows_by_name: dict[str, dict[str, object]] = {}
    workflow_versions: list[dict[str, object]] = []
    code_schedules: list[dict[str, object]] = []

    def _add_ret(family: str, ret: Retention) -> None:
        key = (family, 'FOREVER' if ret._days is None else 'PERIOD', ret._days)
        if key not in ret_seen:
            ret_seen.add(key)
            entry = _retention_dict(ret)
            entry['family'] = family
            retention_classes.append(entry)

    def _add_run_limit(rl: RunLimit | KeyedRunLimit | None) -> None:
        if rl is None:
            return
        if isinstance(rl, RunLimit):
            base, scope, key_field = rl, 'WHOLE_LIMIT', None
        else:
            base, scope, key_field = rl._limit, rl._scope, rl._field
        if base._name not in run_limits_seen:
            run_limits_seen[base._name] = {
                'name': base._name,
                'initial_max_open': base._initial_max_open,
                'place_reuse_after_us': None if base._place_reuse_delay is None else td_us(base._place_reuse_delay),
                'when_full': base._when_full.value,
                'key_field': key_field,
                'scope': scope,
            }

    for t in definitions._tasks:
        if isinstance(t, Task):
            _add_ret('TASK', retention_of(cast('Task[Any, Any, Any]', t)))
            _add_run_limit(t._run_limit)
            decl_codes = sorted(t._error_map.keys())
            error_codes_seen.update(decl_codes)
            tasks_list.append(
                {
                    'kind': 'QUEUED',
                    'name': t.name,
                    'queue_name': t._execution.queue.name,
                    'execution_mode': t._execution.kind.value,
                    'run_limit': _run_limit_binding(t._run_limit),
                    'timeout_micros': td_us(t._timeout),
                    'cancel_grace_micros': None if t._execution._cancel_grace is None else td_us(t._execution._cancel_grace),
                    'retry': retry_dict(t._retry),
                    'declared_error_codes': decl_codes,
                    'published_value_names': [p.name for p in t._published],
                }
            )
            task_checks.append(
                {
                    'task_name': t.name,
                    'timeout_us': td_us(t._timeout),
                    'declared_error_codes': decl_codes,
                    'retry_codes': _retry_check_entries(t._retry),
                }
            )
        elif isinstance(t, DatabaseStepTask):
            decl_codes = sorted(t._error_map.keys())
            error_codes_seen.update(decl_codes)
            tasks_list.append(
                {
                    'kind': 'DATABASE_STEP',
                    'name': t.name,
                    'timeout_micros': td_us(t._timeout),
                    'retry': retry_dict(t._retry),
                    'declared_error_codes': decl_codes,
                    'published_value_names': [],
                }
            )
            task_checks.append(
                {
                    'task_name': t.name,
                    'timeout_us': td_us(t._timeout),
                    'declared_error_codes': decl_codes,
                    'retry_codes': _retry_check_entries(t._retry),
                }
            )

    for wf in definitions._workflows:
        wf_impl = cast('WorkflowDefinition', wf)
        _add_ret('WORKFLOW', retention_of(wf_impl))
        _add_run_limit(wf_impl._run_limit)
        error_codes_seen.update(wf_impl._error_map.keys())
        form = 'DURABLE_FUNCTION' if isinstance(wf, DurableFunction) else 'GRAPH'
        sig_entries: list[dict[str, object]] = []
        sig_names: list[str] = []
        for s in wf_impl._signals:
            s_name = _declared_signal_name(s, 'compile.signal')
            sig_entries.append({'name': s_name, 'buffer_limit': _declared_buffer_limit(s)})
            sig_names.append(s_name)
        if wf.name not in workflows_by_name:
            workflows_by_name[wf.name] = {
                'name': wf.name,
                'form': form,
                'signals': sig_entries,
                'published_value_names': [p.name for p in wf_impl._published],
            }
        else:
            existing = workflows_by_name[wf.name]
            existing_sigs = cast('list[dict[str, object]]', existing['signals'])
            existing_names = {str(s['name']) for s in existing_sigs}
            for se in sig_entries:
                if str(se['name']) not in existing_names:
                    existing_sigs.append(se)
            existing_pubs = cast('list[str]', existing['published_value_names'])
            for p in wf_impl._published:
                if p.name not in existing_pubs:
                    existing_pubs.append(p.name)

        ver_entry: dict[str, object] = {
            'workflow_name': wf.name,
            'version': wf.version,
            'wake_up_queue': wf_impl._execution.queue.name,
            'wake_up_priority': wf_impl._execution.queue._priority,
            'execution_mode': wf_impl._execution.kind.value,
            'run_limit': _run_limit_binding(wf_impl._run_limit),
            'run_deadline_us': None if wf_impl._deadline is None else td_us(wf_impl._deadline),
            'form': form,
            'run_hooks': [_hook_target_dict(h) for h in wf_impl._end_hooks],
            'step_definitions': [_wait_target_dict(w) for w in wf_impl._waits_on],
            'signals': sig_names,
        }
        if isinstance(wf, DurableFunction):
            ver_entry['max_steps_per_segment'] = wf._max_steps_per_segment
            ver_entry['observed_definitions'] = [_wait_target_dict(w) for w in wf_impl._waits_on]
            ver_entry['sent_definitions'] = []
        workflow_versions.append(ver_entry)

    for sched in definitions._schedules:
        code_schedule = _compile_code_schedule(sched, _add_ret, definitions._default_retention)
        if code_schedule is not None:
            code_schedules.append(code_schedule)

    app_defs: dict[str, object] = {
        'queues': _collect_queue_declarations(definitions),
        'retention_classes': retention_classes,
        'error_codes': sorted(error_codes_seen),
        'run_limits': list(run_limits_seen.values()),
        'tasks': tasks_list,
        'workflows': list(workflows_by_name.values()),
        'workflow_versions': workflow_versions,
        'code_schedules': code_schedules,
        'cluster_settings': _compile_cluster_settings(cluster),
    }
    return app_defs, task_checks


def _declared_buffer_limit(signal_cls: type[object]) -> int:
    """The buffer limit that `@horsies.signal` set. The spec has no default: a class without one is a defect."""
    limit = getattr(signal_cls, SIGNAL_BUFFER_LIMIT_ATTR, None)
    if not isinstance(limit, int) or isinstance(limit, bool):
        raise HorsiesDefect('compile.signal', f'signal class {signal_cls.__name__} has no buffer limit from @horsies.signal')
    return limit


def _compile_code_schedule(
    sched: Schedule,
    add_ret: Callable[[str, Retention], None],
    default_retention: Retention,
) -> dict[str, object] | None:
    """The code schedule for the core, or `None` for a schedule whose input does not encode.

    Such a schedule is not compiled: the read of the definitions reports `SCHEDULE_INPUT_DOES_NOT_FIT`, and `create`
    and `check` refuse on it. No input is made up. A database step has no retention of its own: the schedule that names
    one takes the `default_retention` of the definitions (the core refuses that target, `SCHEDULE_TARGET_NOT_QUEUED_TASK`,
    and the wire needs a retention).
    """
    from horsies._definitions import DatabaseStepTask, Retention, Task, retention_of

    target: Any = sched._target  # `Any`: a caller can pass a database step; the core refuses it below
    if sched._retention is not None:
        ret = sched._retention
    elif isinstance(target, DatabaseStepTask):
        ret = default_retention
    else:
        ret = retention_of(target)
    if isinstance(target, (Task, DatabaseStepTask)):
        add_ret('TASK', ret)
        target_dict: dict[str, object] = {
            'kind': 'TASK',
            'task_name': target.name,
            'priority': sched._priority,
            'deadline_after_us': None if sched._deadline_after is None else td_us(sched._deadline_after),
            'retention': _retention_dict(ret),
        }
    else:
        add_ret('WORKFLOW', ret)
        target_dict = {
            'kind': 'WORKFLOW',
            'workflow_name': target.name,
            'version': target.version,
            'retention': _retention_dict(ret),
        }
    encoded_input = encode_value(sched._input)
    if isinstance(encoded_input, Err):
        return None
    input_bytes = encoded_input.value
    return {
        'name': sched._name,
        'target': target_dict,
        'pattern_json': sched._pattern._text_for_core,
        'time_zone': sched._timezone.key,
        'catch_up': sched._catch_up,
        'input': input_bytes,
    }


def wrap_task_body(task: Task[Any, Any, Any], *, stand_in: Callable[..., Any] | None = None) -> tuple[Callable[..., Any], bool]:
    """Wrap a Python task body (or TestRuntime stand-in) for `bridge/src/app_code.rs`."""
    from horsies._blocking import Attempt
    from horsies._context import AsyncAttempt

    fn = stand_in if stand_in is not None else task._body
    is_async = inspect.iscoroutinefunction(fn)
    in_tp = task._input_type
    ok_tp = task._ok_type

    if is_async:

        async def _async_runner(core_attempt: _core.CoreAttempt, raw_input: bytes) -> dict[str, object]:
            ledger, token = begin_ledger()
            try:
                decoded_in = decode_bytes(raw_input, in_tp)
                if isinstance(decoded_in, Err):
                    return _stored_input_unreadable_end(decoded_in.error)
                res = await fn(AsyncAttempt(core_attempt), decoded_in.value)
                return _encode_task_end(res, ledger, ok_tp)
            except (Exception, KeyboardInterrupt) as exc:
                return {'kind': 'UNHANDLED', 'message': exception_end_text(exc)}
            finally:
                end_ledger(token)

        return _async_runner, False

    def _sync_runner(core_attempt: _core.CoreAttempt, raw_input: bytes) -> dict[str, object]:
        ledger, token = begin_ledger()
        try:
            decoded_in = decode_bytes(raw_input, in_tp)
            if isinstance(decoded_in, Err):
                return _stored_input_unreadable_end(decoded_in.error)
            res = fn(Attempt(core_attempt), decoded_in.value)
            return _encode_task_end(res, ledger, ok_tp)
        except (Exception, KeyboardInterrupt) as exc:
            return {'kind': 'UNHANDLED', 'message': exception_end_text(exc)}
        finally:
            end_ledger(token)

    return _sync_runner, True


def wrap_database_step_body(
    task: DatabaseStepTask[Any, Any, Any], *, stand_in: Callable[..., Any] | None = None
) -> tuple[Callable[..., Any], bool]:
    """Wrap a Python `DatabaseStepTask` body (or TestRuntime stand-in) for `bridge/src/app_code.rs`."""
    from horsies._app import AsyncCallerTransaction
    from horsies._blocking import CallerTransaction

    fn = stand_in if stand_in is not None else task._body
    is_async = inspect.iscoroutinefunction(fn)
    in_tp = task._input_type
    ok_tp = task._ok_type

    if is_async:

        async def _async_runner(core_tx: _core.CoreStepTx, raw_input: bytes) -> dict[str, object]:
            ledger, token = begin_ledger()
            try:
                decoded_in = decode_bytes(raw_input, in_tp)
                if isinstance(decoded_in, Err):
                    return _stored_input_unreadable_end(decoded_in.error)
                tx = AsyncCallerTransaction._for_database_step(AsyncStepConnection(core_tx), core_tx)
                res = await fn(tx, decoded_in.value)
                return _encode_task_end(res, ledger, ok_tp)
            except (Exception, KeyboardInterrupt) as exc:
                return {'kind': 'UNHANDLED', 'message': exception_end_text(exc)}
            finally:
                end_ledger(token)

        return _async_runner, False

    def _sync_runner(core_tx: _core.CoreStepTx, raw_input: bytes) -> dict[str, object]:
        ledger, token = begin_ledger()
        try:
            decoded_in = decode_bytes(raw_input, in_tp)
            if isinstance(decoded_in, Err):
                return _stored_input_unreadable_end(decoded_in.error)
            tx = CallerTransaction._for_database_step(BlockingStepConnection(core_tx), core_tx)
            res = fn(tx, decoded_in.value)
            return _encode_task_end(res, ledger, ok_tp)
        except (Exception, KeyboardInterrupt) as exc:
            return {'kind': 'UNHANDLED', 'message': exception_end_text(exc)}
        finally:
            end_ledger(token)

    return _sync_runner, True


def _built_in_failure_end(code: BuiltInCode, message: str) -> dict[str, object]:
    """The end of a body with a built-in failure code and a message. No value is stored."""
    return {'kind': 'DECLARED_ERROR', 'error_code': code.value, 'error_message': message, 'error_data': None}


def _stored_input_unreadable_end(failure: DecodeFailure) -> dict[str, object]:
    """The end of an attempt whose stored input does not decode into the input type. No body runs."""
    return _built_in_failure_end(
        BuiltInCode.STORED_INPUT_UNREADABLE, f'the stored input does not read as the input type: {failure.message}'
    )


def _encode_task_end(res: object, ledger: LookedAtLedger, ok_tp: object) -> dict[str, object]:
    """The end of a task body: the result, or the end that the core builds for a failed outcome that the body left
    unlooked at (`UNHANDLED_FAILED_OUTCOME`, `UNHANDLED_MAYBE_OUTCOME` for a Maybe) or returned
    (`FAILED_OUTCOME_RETURNED`). The client names the call and the outcome. The core builds the code and the message.
    """
    match judge_body_end(res, ledger):
        case UnhandledMaybeOutcome(call=call, outcome_type=outcome_type):
            return {'kind': 'UNHANDLED_MAYBE_OUTCOME', 'call': call, 'outcome': outcome_type}
        case UnhandledFailedOutcome(call=call, outcome_type=outcome_type):
            return {'kind': 'UNHANDLED_FAILED_OUTCOME', 'call': call, 'outcome': outcome_type}
        case FailedOutcomeReturned(call=call, outcome_type=outcome_type, reason_code=reason_code):
            return {
                'kind': 'FAILED_OUTCOME_RETURNED',
                'call': call,
                'outcome': outcome_type,
                'reason_code': reason_code,
            }
        case BodyEndClean():
            return _encode_task_result(res, ok_tp)


def _encode_task_result(res: object, ok_tp: object) -> dict[str, object]:
    """The end of a body that returned `res`.

    `Ok(value)`: the value must encode and must read back as the declared type, or the end is
    `RETURN_TYPE_MISMATCH` and nothing is stored. `Err(error)`: a declared error whose data must encode. Anything
    else is `RETURN_NOT_A_TASK_RESULT`.
    """
    if isinstance(res, Ok):
        encoded = encode_value(cast('Ok[object]', res).value)
        if isinstance(encoded, Err):
            return _built_in_failure_end(
                BuiltInCode.RETURN_TYPE_MISMATCH, f'the return value cannot be encoded: {encoded.error.message}'
            )
        read_back = decode_bytes(encoded.value, ok_tp)
        if isinstance(read_back, Err):
            return _built_in_failure_end(
                BuiltInCode.RETURN_TYPE_MISMATCH,
                f'the return value does not fit the declared type: {read_back.error.message}',
            )
        return {'kind': 'OK', 'output': encoded.value}
    if isinstance(res, Err):
        payload = extract_declared_error_payload(cast('Err[object]', res).error)
        if isinstance(payload, Err):
            return _built_in_failure_end(
                BuiltInCode.RETURN_TYPE_MISMATCH,
                f'the data of the declared error cannot be encoded: {payload.error.message}',
            )
        code, msg, data_bytes = payload.value
        return {'kind': 'DECLARED_ERROR', 'error_code': code, 'error_message': msg, 'error_data': data_bytes}
    return _built_in_failure_end(
        BuiltInCode.RETURN_NOT_A_TASK_RESULT, f'the body returned {type(res).__name__}, not Ok or Err'
    )


def _wrap_graph_builder(wf: Graph[Any, Any]) -> Callable[[str, int, bytes], str]:
    from horsies._context import GraphBuilder

    def _run_builder(_name: str, _version: int, raw_input: bytes) -> str:
        decoded_in = decode_bytes(raw_input, wf._input_type)
        if isinstance(decoded_in, Err):
            raise HorsiesDefect(
                f'graph {wf.name} v{wf.version}',
                f'the stored input does not decode into the input type: {decoded_in.error.message}',
            )
        state = GraphBuildState()
        end_obj = wf._builder(GraphBuilder(state), decoded_in.value)
        return state.to_blueprint_json(end_obj)

    return _run_builder


def _make_value_checker(tp: object) -> Callable[[bytes], str | None]:
    def _check(raw: bytes) -> str | None:
        decoded = decode_bytes(raw, tp)
        if isinstance(decoded, Err):
            return decoded.error.message
        return None

    return _check


def compile_app_code(
    definitions: Definitions,
    *,
    worker: Worker | None = None,
    value_codec: ValueCodec | None = None,
    event_loop: object | None = None,
) -> dict[str, object]:
    """Compile Python task/db-step/workflow bodies, value checks, hooks, and codec for `parse_app_code`."""
    from horsies._definitions import DatabaseStepTask, DurableFunction, Graph, Task

    tasks_map: dict[str, dict[str, object]] = {}
    db_steps_map: dict[str, dict[str, object]] = {}
    durable_list: list[dict[str, object]] = []
    graph_list: list[dict[str, object]] = []
    value_types: list[dict[str, object]] = []

    for t in definitions._tasks:
        if isinstance(t, Task):
            t_impl = cast('Task[Any, Any, Any]', t)
            runner, is_blocking = wrap_task_body(t_impl)
            tasks_map[t_impl.name] = {'is_blocking': is_blocking, 'body': runner}
            value_types.append({'kind': 'TASK_INPUT', 'name': t_impl.name, 'check': _make_value_checker(t_impl._input_type)})
            value_types.append({'kind': 'TASK_OUTCOME', 'name': t_impl.name, 'check': _make_value_checker(t_impl._ok_type)})
        elif isinstance(t, DatabaseStepTask):
            db_impl = cast('DatabaseStepTask[Any, Any, Any]', t)
            runner, is_blocking = wrap_database_step_body(db_impl)
            db_steps_map[db_impl.name] = {'is_blocking': is_blocking, 'body': runner}
            value_types.append({'kind': 'TASK_INPUT', 'name': db_impl.name, 'check': _make_value_checker(db_impl._input_type)})
            value_types.append({'kind': 'TASK_OUTCOME', 'name': db_impl.name, 'check': _make_value_checker(db_impl._ok_type)})

    seen_wf_keys: set[tuple[str, int]] = set()
    for wf in definitions._workflows:
        wf_key = (wf.name, wf.version)
        if wf_key in seen_wf_keys:
            continue
        seen_wf_keys.add(wf_key)
        wf_impl = cast('WorkflowDefinition', wf)
        value_types.append(
            {'kind': 'WORKFLOW_INPUT', 'name': wf.name, 'version': wf.version, 'check': _make_value_checker(wf_impl._input_type)}
        )
        value_types.append(
            {'kind': 'WORKFLOW_OUTCOME', 'name': wf.name, 'version': wf.version, 'check': _make_value_checker(wf_impl._ok_type)}
        )
        if isinstance(wf, DurableFunction):
            df_impl = cast('DurableFunction[Any, Any, Any]', wf)
            durable_list.append(
                {
                    'workflow_name': wf.name,
                    'version': wf.version,
                    'max_steps_per_segment': df_impl._max_steps_per_segment,
                    'is_blocking': not df_impl._is_async,
                    'body': wrap_async_durable_body(df_impl, value_codec=value_codec)
                    if df_impl._is_async
                    else wrap_blocking_durable_body(df_impl, value_codec=value_codec),
                }
            )
        elif isinstance(wf, Graph):
            gr_impl = cast('Graph[Any, Any]', wf)
            graph_list.append(
                {
                    'workflow_name': wf.name,
                    'version': wf.version,
                    'builder': _wrap_graph_builder(gr_impl),
                }
            )

    child_start: list[dict[str, object]] = []
    if worker is not None and worker._child_process_start is not None:
        hook_fn = worker._child_process_start._function
        if inspect.iscoroutinefunction(hook_fn):

            async def _async_hook(_kind: str) -> None:
                await hook_fn()

            child_start.append({'name': 'child_process_start', 'is_blocking': False, 'hook': _async_hook})
        else:

            def _sync_hook(_kind: str) -> None:
                res = hook_fn()
                if inspect.isawaitable(res):
                    import asyncio

                    async def _await_res() -> None:
                        await res

                    asyncio.run(_await_res())

            child_start.append({'name': 'child_process_start', 'is_blocking': True, 'hook': _sync_hook})

    return {
        'event_loop': event_loop,
        'tasks': tasks_map,
        'database_steps': db_steps_map,
        'workflows': {'durable': durable_list, 'graphs': graph_list},
        'value_types': value_types,
        'child_start': child_start,
        'value_codec': None if value_codec is None else ValueCodecBridgeAdapter(value_codec),
    }


def compile_database_config(db: Database) -> dict[str, object]:
    return {
        'url': db._url,
        'pooler_session_url': db._pooler_session_url,
        'pool_size': db._pool_size,
        'acquire_timeout_us': td_us(db._acquire_timeout),
        'recycle_after_us': td_us(db._recycle_after),
        'tcp_user_timeout_us': td_us(db._tcp_user_timeout),
    }


def _default_child_launch() -> dict[str, object]:
    """A worker started by `horsies worker <app>` (it sets the locator) starts children of the locator. Any other
    worker starts each child as its own command line again (`child_entry`). An entry that cannot be run again gets the
    locator program here; `serve()` refuses that entry before any child starts."""
    app_locator = os.environ.get('HORSIES_APP_LOCATOR', '')
    if app_locator:
        locator_args = ['-m', 'horsies.core.worker.child_main', '--app', app_locator]
        return {'command': {'program': sys.executable, 'args': locator_args}, 'preload': None, 'log_level': 'INFO'}
    entry = read_worker_entry(list(sys.orig_argv), interactive=bool(sys.flags.interactive))
    rerun_args = child_launch_arguments(entry)
    child_args = rerun_args if rerun_args is not None else ['-m', 'horsies.core.worker.child_main']
    return {
        'command': {'program': sys.executable, 'args': child_args},
        'preload': None,
        'log_level': 'INFO',
    }


def compile_client_config(
    definitions: Definitions,
    *,
    database: Database,
    worker: Worker | None,
    scheduler: Scheduler | None,
    app_databases: tuple[AppDatabase, ...],
    telemetry: Telemetry,
    refuse_sends_and_starts: bool,
    give_up_after: timedelta | None = None,
) -> dict[str, object]:
    from horsies._app import LogFormat

    app_dbs: dict[str, dict[str, object]] = {}
    for adb in app_databases:
        rw = adb._relay_wake
        if rw._kind == 'LISTEN_ON_DATABASE_URL':
            rw_dict: dict[str, object] = {'kind': 'LISTEN_ON_DATABASE_URL'}
        elif rw._kind == 'LISTEN_ON_SESSION_URL':
            rw_dict = {'kind': 'LISTEN_ON_SESSION_URL', 'session_url': rw._session_url}
        else:
            if rw._every is None:
                raise HorsiesDefect('compile.relay_wake', f'a poll relay wake of the app database {adb._name} has no interval')
            rw_dict = {'kind': 'POLL', 'every_micros': td_us(rw._every)}
        app_dbs[adb._name] = {
            'kind': 'SEPARATE',
            'url': adb._url,
            'schema': adb._schema,
            'relay_wake': rw_dict,
        }

    worker_dict: dict[str, object] | None = None
    if worker is not None:
        worker_dict = {
            'name': worker._name,
            'queues': _collect_queues(definitions),
            'launch': _default_child_launch(),
            'isolated': None
            if worker._isolated is None
            else {
                'count': worker._isolated._count,
                'recycle_after_count': worker._isolated._recycle_after_count,
                'recycle_above_memory_bytes': worker._isolated._recycle_above_memory_bytes,
            },
            'shared_async': None
            if worker._shared_async is None
            else {
                'count': worker._shared_async._count,
                'seats_per_process': worker._shared_async._seats_per_process,
                'max_drain_time_us': td_us(worker._shared_async._max_drain_time),
                'database_step_connections': worker._shared_async._database_step_connections,
                'recycle_after_count': worker._shared_async._recycle_after_count,
                'recycle_above_memory_bytes': worker._shared_async._recycle_above_memory_bytes,
            },
            'shared_thread': None
            if worker._shared_thread is None
            else {
                'count': worker._shared_thread._count,
                'seats_per_process': worker._shared_thread._seats_per_process,
                'max_drain_time_us': td_us(worker._shared_thread._max_drain_time),
                'database_step_connections': worker._shared_thread._database_step_connections,
                'recycle_after_count': worker._shared_thread._recycle_after_count,
                'recycle_above_memory_bytes': worker._shared_thread._recycle_above_memory_bytes,
            },
            'workflows': None
            if worker._workflows is None
            else {
                'wake_up_crash_limit': worker._workflows._wake_up_crash_limit,
                'wake_up_time_limit_us': td_us(worker._workflows._wake_up_time_limit),
                'wake_up_time_slice_us': td_us(worker._workflows._wake_up_time_slice),
                'linger_us': td_us(worker._workflows._linger),
            },
            'prefetch_buffer': 0 if worker._prefetch_buffer is None else worker._prefetch_buffer,
            'child_process_start_timeout_us': None
            if worker._child_process_start is None
            else td_us(worker._child_process_start._max_duration),
            'claim_lease_us': td_us(worker._claim_lease),
            'beat_interval_us': td_us(worker._beat_interval),
            'self_stop_after_us': td_us(worker._self_stop_after),
            'liveness_margin_us': td_us(worker._liveness_margin),
            'shutdown_wait_limit_us': td_us(worker._shutdown_wait_limit),
            'parent_cpu': worker._parent_cpu.value,
        }

    sched_dict = None if scheduler is None else {'check_interval_us': td_us(scheduler._check_interval)}
    logs = cast('object', telemetry._logs)
    tel_dict: dict[str, object] = {
        'logs': logs.value if isinstance(logs, LogFormat) else logs,
        'metrics_port': telemetry._metrics_port,
        'otlp_trace': telemetry._otlp_trace_endpoint,
    }
    return {
        'database': compile_database_config(database),
        'app_databases': app_dbs,
        'worker': worker_dict,
        'scheduler': sched_dict,
        'telemetry': tel_dict,
        'sends_and_starts_allowed': not refuse_sends_and_starts,
        'give_up_after_micros': None if give_up_after is None else td_us(give_up_after),
    }


def _merge_listed_targets(
    dest: list[dict[str, str]],
    candidates: list[tuple[str, str]],
    listed_tasks: set[str],
    listed_workflows: set[str],
) -> None:
    existing = {(item['kind'], item['name']) for item in dest}
    for kind, name in candidates:
        if (kind, name) in existing:
            continue
        if (kind == 'TASK' and name in listed_tasks) or (kind == 'WORKFLOW' and name in listed_workflows):
            existing.add((kind, name))
            dest.append({'kind': kind, 'name': name})


def _targets_of_unresolved_calls(
    unresolved: list[str], definitions: Definitions, own: tuple[str, int]
) -> list[tuple[str, str]]:
    """The step targets of the call sites that a scan cannot resolve: every task for a step call, every other workflow
    for a child call, everything for a body or a context that the scan cannot read (rule of the wait edges: a missed
    edge stops a run at run time; an extra edge can only refuse a valid program)."""
    wants_tasks = any(kind in (UNRESOLVED_STEP, UNREADABLE_BODY) for kind in unresolved)
    wants_workflows = any(kind in (UNRESOLVED_CHILD, UNREADABLE_BODY) for kind in unresolved)
    targets: list[tuple[str, str]] = []
    if wants_tasks:
        targets.extend(('TASK', t.name) for t in definitions._tasks)
    if wants_workflows:
        targets.extend(('WORKFLOW', wf.name) for wf in definitions._workflows if wf.name != own[0])
    return targets


def _enrich_workflow_version_targets(
    app_defs: dict[str, object],
    definitions: Definitions,
    blueprints: list[dict[str, object]],
    body_scans: list[dict[str, object]],
) -> None:
    listed_tasks = {t.name for t in definitions._tasks}
    listed_workflows = {wf.name for wf in definitions._workflows}
    versions = cast('list[dict[str, object]]', app_defs['workflow_versions'])
    by_key = {(str(v['workflow_name']), int(cast('int', v['version']))): v for v in versions}

    for bp in blueprints:
        key = (str(bp['workflow_name']), int(cast('int', bp['version'])))
        ver = by_key.get(key)
        if ver is None:
            continue
        raw_json = bp.get('blueprint_json')
        if not isinstance(raw_json, str):
            continue
        try:
            doc = cast('dict[str, object]', json.loads(raw_json))
        except Exception:
            continue
        nodes = cast('list[dict[str, object]]', doc.get('nodes', []))
        found_targets: list[tuple[str, str]] = []
        for node in nodes:
            body = cast('dict[str, object]', node.get('body', {}))
            if 'TASK' in body:
                t_body = cast('dict[str, object]', body['TASK'])
                found_targets.append(('TASK', str(t_body['task_name'])))
            elif 'CHILD_WORKFLOW' in body:
                c_body = cast('dict[str, object]', body['CHILD_WORKFLOW'])
                found_targets.append(('WORKFLOW', str(c_body['workflow_name'])))
        _merge_listed_targets(
            cast('list[dict[str, str]]', ver['step_definitions']),
            found_targets,
            listed_tasks,
            listed_workflows,
        )

    for scan in body_scans:
        key = (str(scan['workflow_name']), int(cast('int', scan['version'])))
        ver = by_key.get(key)
        if ver is None:
            continue
        step_cands: list[tuple[str, str]] = [
            (str(item['kind']), str(item['name']))
            for item in cast('list[dict[str, str]]', scan.get('step_calls', []))
        ]
        for inline_name in cast('list[str]', scan.get('inline_step_tasks', [])):
            step_cands.append(('TASK', inline_name))
        step_cands.extend(_targets_of_unresolved_calls(cast('list[str]', scan.get('unresolved_calls', [])), definitions, key))
        _merge_listed_targets(
            cast('list[dict[str, str]]', ver['step_definitions']),
            step_cands,
            listed_tasks,
            listed_workflows,
        )
        obs_cands = [
            (str(item['kind']), str(item['name']))
            for item in cast('list[dict[str, str]]', scan.get('observed_calls', []))
        ]
        if 'observed_definitions' in ver:
            _merge_listed_targets(
                cast('list[dict[str, str]]', ver['observed_definitions']),
                obs_cands,
                listed_tasks,
                listed_workflows,
            )
        sent_cands = [
            (str(item['kind']), str(item['name']))
            for item in cast('list[dict[str, str]]', scan.get('sent_calls', []))
        ]
        if 'sent_definitions' in ver:
            _merge_listed_targets(
                cast('list[dict[str, str]]', ver['sent_definitions']),
                sent_cands,
                listed_tasks,
                listed_workflows,
            )


def compile_check_inputs(definitions: Definitions) -> dict[str, object]:
    app_defs, task_checks = compile_app_definitions(definitions)
    found = run_client_checks(definitions)
    blueprints, body_scans, host_problems = found.blueprints, found.body_scans, found.host_problems
    _enrich_workflow_version_targets(app_defs, definitions, blueprints, body_scans)
    code = compile_app_code(definitions)
    return {
        'code': code,
        'definitions': app_defs,
        'host_problems': host_problems,
        'blueprints': blueprints,
        'task_checks': task_checks,
        'body_scans': body_scans,
    }


def compile_client_inputs(
    definitions: Definitions,
    *,
    database: Database,
    worker: Worker | None,
    scheduler: Scheduler | None,
    app_databases: tuple[AppDatabase, ...],
    telemetry: Telemetry,
    value_codec: ValueCodec | None,
    refuse_sends_and_starts: bool,
    give_up_after: timedelta | None,
) -> dict[str, object]:
    cluster = worker._cluster if worker is not None else None
    app_defs, task_checks = compile_app_definitions(definitions, cluster=cluster)
    found = run_client_checks(definitions)
    blueprints, body_scans, host_problems = found.blueprints, found.body_scans, found.host_problems
    _enrich_workflow_version_targets(app_defs, definitions, blueprints, body_scans)
    code = compile_app_code(definitions, worker=worker, value_codec=value_codec)
    config = compile_client_config(
        definitions,
        database=database,
        worker=worker,
        scheduler=scheduler,
        app_databases=app_databases,
        telemetry=telemetry,
        refuse_sends_and_starts=refuse_sends_and_starts,
        give_up_after=give_up_after,
    )
    return {
        'config': config,
        'code': code,
        'definitions': app_defs,
        'host_problems': host_problems,
        'blueprints': blueprints,
        'task_checks': task_checks,
        'body_scans': body_scans,
    }


def compile_test_runtime_inputs(definitions: Definitions) -> dict[str, object]:
    app_defs, task_checks = compile_app_definitions(definitions)
    found = run_client_checks(definitions)
    blueprints, body_scans, host_problems = found.blueprints, found.body_scans, found.host_problems
    _enrich_workflow_version_targets(app_defs, definitions, blueprints, body_scans)
    code = compile_app_code(definitions)
    return {
        'code': code,
        'definitions': app_defs,
        'host_problems': host_problems,
        'blueprints': blueprints,
        'task_checks': task_checks,
        'body_scans': body_scans,
    }


def decode_config_problems(raw_problems: object) -> tuple[ConfigProblem, ...]:
    """The problems of a core check answer, as public problems. A passed check sends its findings here. Pure."""
    from horsies._app import CheckSubject, ConfigProblem

    items = cast('list[dict[str, str]]', raw_problems)
    return tuple(
        ConfigProblem(
            code=CheckProblemCode(p['code']),
            severity='PROBLEM' if p['severity'] == 'PROBLEM' else 'FINDING',
            subject=CheckSubject(text=p['subject']),
            detail=p['detail'],
        )
        for p in items
    )


def decode_invalid_config(raw_problems: object, call: CallName) -> InvalidConfig:
    from horsies._app import CheckSubject, ConfigProblem, InvalidConfig

    items = cast('list[dict[str, str]]', raw_problems)
    parsed: list[ConfigProblem] = [
        ConfigProblem(
            code=CheckProblemCode(p['code']),
            severity='PROBLEM' if p['severity'] == 'PROBLEM' else 'FINDING',
            subject=CheckSubject(text=p['subject']),
            detail=p['detail'],
        )
        for p in items
    ]
    if not parsed:
        parsed.append(
            ConfigProblem(
                code=CheckProblemCode.VALUE_OUT_OF_BOUND,
                severity='PROBLEM',
                subject=CheckSubject(text='config'),
                detail='configuration check failed',
            )
        )
    return InvalidConfig(problems=(parsed[0], *parsed[1:]), call=call)


GIVE_UP_AFTER_MAXIMUM_MICROSECONDS: Final[int] = 18_446_744_073_709_551_615
"""The most that the core stores for `give_up_after`: whole microseconds that fit 64 bits (`GiveUpAfter::from_micros`)."""


def give_up_after_problem(give_up_after: timedelta | None) -> ConfigProblem | None:
    """A `VALUE_OUT_OF_BOUND` problem when `give_up_after` is negative or above `GIVE_UP_AFTER_MAXIMUM_MICROSECONDS`.
    Zero is allowed: it means one try (the meaning of the core). `None` is the default of the core. Pure."""
    from horsies._app import CheckSubject as PublicCheckSubject, ConfigProblem as PublicConfigProblem

    if give_up_after is None:
        return None
    microseconds = td_us(give_up_after)
    detail: str
    if microseconds < 0:
        detail = f'give_up_after is {give_up_after}; the least is 0 (one try)'
    elif microseconds > GIVE_UP_AFTER_MAXIMUM_MICROSECONDS:
        detail = f'give_up_after is {give_up_after}; the most is {GIVE_UP_AFTER_MAXIMUM_MICROSECONDS} microseconds'
    else:
        return None
    return PublicConfigProblem(
        code=CheckProblemCode.VALUE_OUT_OF_BOUND,
        severity='PROBLEM',
        subject=PublicCheckSubject(text='give_up_after'),
        detail=detail,
    )


def schedule_pattern_refusal(definitions: Definitions, call: CallName) -> InvalidConfig | None:
    """`InvalidConfig` for the schedule patterns that the core cannot parse (`CRON_EXPRESSION_MALFORMED`,
    `DURATION_NOT_WHOLE_SECONDS`, `VALUE_OUT_OF_BOUND`). `None` when every pattern parses. The core builds the other
    checks from parsed patterns, so they run after the patterns are fixed. Pure."""
    from horsies._app import InvalidConfig as PublicInvalidConfig

    schedules = [(sched._name, sched._pattern._text_for_core) for sched in definitions._schedules]
    problems = decode_config_problems(_core.schedule_pattern_problems(schedules))
    if not problems:
        return None
    return PublicInvalidConfig(problems=(problems[0], *problems[1:]), call=call)


def client_refusal(
    definitions: Definitions,
    call: CallName,
    *,
    give_up_after: timedelta | None = None,
    settings: ClientSettings | None = None,
) -> InvalidConfig | None:
    """`InvalidConfig` when a value is outside the bound the core stores, else `None`.

    It checks `give_up_after`, the bounds of the tasks and queues of `definitions` (`definition_bound_problems`), and,
    when `settings` is given, the bounds of the settings of the app (`config_bound_problems`). Every problem is in
    the one refusal, after the problems that the core finds in the definitions, so the definitions are refused all at
    once. A schedule pattern that the core cannot parse is refused with these bounds and without the core check of the
    definitions (`schedule_pattern_refusal`): the core builds its checks from parsed patterns. A host problem is not decided here: `create` sends it, and the core gives it its severity. Pure, no I/O.
    """
    from horsies._app import InvalidConfig as PublicInvalidConfig

    bounds: list[ConfigProblem] = []
    given_up = give_up_after_problem(give_up_after)
    if given_up is not None:
        bounds.append(given_up)
    worker_configured = settings is not None and settings.config['worker'] is not None
    definition_found = definition_bounds(definitions, queues_checked_by_core=worker_configured)
    bounds.extend(definition_found.problems)
    if settings is not None:
        bounds.extend(config_bound_problems(settings.config, settings.cluster_settings))
    pattern_refusal = schedule_pattern_refusal(definitions, call)
    if pattern_refusal is not None:
        refused = (*pattern_refusal.problems, *bounds)
        return PublicInvalidConfig(problems=(refused[0], *refused[1:]), call=call)
    if not bounds:
        return None
    core_problems: tuple[ConfigProblem, ...] = ()
    if definition_found.core_can_read:
        raw = _core.check_definitions(compile_check_inputs(definitions))
        if not raw.get('ok'):
            core_problems = decode_invalid_config(required_field(raw, 'problems', 'client_refusal'), call).problems
    problems = (*core_problems, *bounds)
    return PublicInvalidConfig(problems=(problems[0], *problems[1:]), call=call)


@dataclasses.dataclass(frozen=True)
class ClientSettings:
    """The compiled settings of an app, as the bound check reads them: the config of the client and the cluster
    settings of its worker."""

    config: Mapping[str, object]
    cluster_settings: Mapping[str, object]


def client_settings_of(
    definitions: Definitions,
    *,
    database: Database,
    worker: Worker | None,
    scheduler: Scheduler | None,
    app_databases: tuple[AppDatabase, ...],
    telemetry: Telemetry,
    refuse_sends_and_starts: bool,
    give_up_after: timedelta | None,
) -> ClientSettings:
    """The compiled settings of the arguments of `create`. Pure."""
    return ClientSettings(
        config=compile_client_config(
            definitions,
            database=database,
            worker=worker,
            scheduler=scheduler,
            app_databases=app_databases,
            telemetry=telemetry,
            refuse_sends_and_starts=refuse_sends_and_starts,
            give_up_after=give_up_after,
        ),
        cluster_settings=_compile_cluster_settings(worker._cluster if worker is not None else None),
    )


def host_findings(host_problems: object) -> list[ConfigProblem]:
    """The host problems that the core gives the severity `FINDING`, as public problems. The core answer of a passed
    `check` does not list findings, so `check` picks them here (see `HOST_FINDING_CODES`)."""
    from horsies._app import CheckSubject as PublicCheckSubject, ConfigProblem as PublicConfigProblem

    return [
        PublicConfigProblem(
            code=CheckProblemCode(cast('str', item['code'])),
            severity='FINDING',
            subject=PublicCheckSubject(text=str(HostSubject.of_wire(cast('dict[str, object]', item['subject'])))),
            detail=cast('str', item['detail']),
        )
        for item in cast('list[dict[str, object]]', host_problems)
        if item['code'] in HOST_FINDING_CODES
    ]


def host_problems_that_block(host_problems: object) -> list[dict[str, object]]:
    """The host problems without the findings (`HOST_FINDING_CODES`)."""
    return [item for item in cast('list[dict[str, object]]', host_problems) if item['code'] not in HOST_FINDING_CODES]
