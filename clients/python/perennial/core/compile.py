"""Compiles Definitions and Client config into dicts for `perennial._core`."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import json
import sys
from collections.abc import Awaitable, Callable, Mapping
from datetime import timedelta
from enum import Enum
from typing import TYPE_CHECKING, Any, Literal, assert_never, cast

import perennial._core as _core
from perennial.core.codec_failures import AboveStoredMaximum
from perennial._catalog.defaults import GIVE_UP_AFTER_MAXIMUM_MICROSECONDS, STORED_VALUE_MAXIMUM
from perennial.core.bridge_dict import BridgeDict
from perennial._class_markers import MatchKeyRule, error_code_of, signal_buffer_limit_of, signal_match_key_rule_of
from perennial._outcome_support import (
    BodyEndClean,
    FailedOutcomeReturned,
    LookedAtLedger,
    UnhandledFailedOutcome,
    UnhandledMaybeOutcome,
    begin_ledger,
    end_ledger,
    judge_body_end,
)
from perennial._reasons import BuiltInCode, CallName, CheckProblemCode, PerennialDefect
from perennial._outcomes import Err, Ok, StopRequested
from perennial.core.caller_tx import AsyncStepConnection, StepConnection, StepWork
from perennial.core.check_problem_codes import check_problem_code_of
from perennial.core.client_checks import HOST_FINDING_CODES, ClientCheckFindings, HostProblem, HostSubject, run_client_checks
from perennial.core.client_checks.bounds import MetricsEndpointWire, config_bound_problems, definition_bounds
from perennial.core.client_checks.durable_scan import DurableBodyScan
from perennial.core.client_checks.graph_check import first_misfit_of_a_node_input
from perennial.core.codec_failures import DecodeFailure, EncodeFailure, TextAboveLimit, has_no_stored_form
from perennial.core.codec_plan import decode_plan_bytes_in_pieces, encode_plan_output_in_pieces, plan_of
from perennial.core.events_conv import decode_origin_dict
from perennial.core.body_log import AppCode, log_raised, task_body
from perennial.core.exception_text import exception_end_text
from perennial.core.codec import (
    ValueCodecBridgeAdapter,
    WalkWork,
    declared_error_classes,
    declared_error_payload_in_pieces,
    encode_value,
)
from perennial.core.pieces import Pieces, at_once, in_later_turns, in_turns
from perennial.core.read_back import difference_after_read_in_pieces, error_difference_after_read_in_pieces, read_can_differ
from perennial.core.retry_wire import retry_declaration, td_us
from perennial.core.worker.import_path import words_before_the_module
from perennial.core.worker.child_entry import (
    LOCATOR_KIND,
    PRELOAD_MODULE,
    launch_arguments,
)
from perennial.core.worker.child_loop import wrap_those_of_the_start_hook
from perennial.core.worker.rerun_entry import interpreter_options, read_worker_entry
from perennial.core.settings import app_locator_of_this_process
from perennial.core.durable import (
    _declared_signal,
    type_text,
    workflow_hook_version,
    wrap_async_durable_body,
    wrap_blocking_durable_body,
)
from perennial.core.graph import GraphBuildState
from perennial.core.returned_outcome import returned_outcome_end
from perennial.core.wire_fields import required_field

if TYPE_CHECKING:
    from perennial._app import (
        AppDatabase,
        ChildPreload,
        ConfigProblem,
        Database,
        DefinitionDefaults,
        IdleClose,
        InvalidConfig,
        ProblemLocation,
        Scheduler,
        Telemetry,
        ValueCodec,
        Worker,
    )
    from perennial._definitions import (
        AnyTask,
        AnyWorkflow,
        Cluster,
        DatabaseStepTask,
        Definitions,
        EndHook,
        Graph,
        KeyedRunLimit,
        OnStopRequest,
        OutputLimit,
        StoredValueLimit,
        Queue,
        Retention,
        Retry,
        RunLimit,
        Schedule,
        Task,
        WorkflowDefinition,
        _NotSetType,
    )


def _td_days(td: timedelta) -> int | float:
    """The length `td` in days, for a declared length in whole days (a window of the cluster settings): an `int` when
    `td` is a whole number of days, else its days with the fraction, as the `float` nearest to the exact quotient (the
    check of the core refuses it with `DURATION_NOT_WHOLE_DAYS`, or `DURATION_NOT_ABOVE_ZERO` at or below zero). No
    length is cut to whole days. Pure."""
    one_day = timedelta(seconds=86_400)
    whole_days, part_of_a_day = divmod(td, one_day)
    match part_of_a_day == timedelta(0):
        case True:
            return whole_days
        case False:
            return td / one_day


def _retention_dict(ret: Retention) -> BridgeDict:
    if ret._days is None:
        return {'kind': 'FOREVER'}
    return {'kind': 'PERIOD', 'days': ret._days}


def _run_limit_binding(rl: RunLimit | KeyedRunLimit | None) -> dict[str, str] | None:
    from perennial._definitions import RunLimit

    if rl is None:
        return None
    if isinstance(rl, RunLimit):
        return {'limit_name': rl._name, 'scope': 'WHOLE_LIMIT'}
    return {'limit_name': rl._limit._name, 'scope': rl._scope}


# SAFETY: value is a definition or configuration object; only a captured site has a tuple `_site`, read by `source_site_of`.
def _site_of(value: object) -> BridgeDict | None:
    from perennial._sites import site_dict, source_site_of

    return site_dict(source_site_of(value))


# SAFETY: cls is a declared error or signal class from the definitions; the `isinstance` check proves it is a class before reading its site.
def _class_site_of(cls: object) -> BridgeDict | None:
    from perennial._sites import class_site, site_dict

    return site_dict(class_site(cls)) if isinstance(cls, type) else None


def _hook_target_dict(hook: EndHook) -> BridgeDict:
    if hook._kind == 'TASK':
        return {
            'kind': 'TASK',
            'task_name': hook._target.name,
            'deadline_us': None if hook._start_within is None else td_us(hook._start_within),
        }
    return {
        'kind': 'WORKFLOW_VERSION',
        'workflow_name': hook._target.name,
        'version': workflow_hook_version(hook),
    }


def _wait_target_dict(defn: AnyTask | AnyWorkflow) -> dict[str, str]:
    from perennial._definitions import AnyWorkflow

    if isinstance(defn, AnyWorkflow):
        return {'kind': 'WORKFLOW', 'name': defn.name}
    return {'kind': 'TASK', 'name': defn.name}


def _declared_value_limit(limit: StoredValueLimit) -> BridgeDict:
    if limit._bytes is None:
        return {'kind': 'LARGEST_STORABLE'}
    return {'kind': 'AT_MOST_BYTES', 'bytes': limit._bytes}


def _compile_cluster_settings(c: Cluster) -> BridgeDict:
    cap_dict = None if c._cluster_cap._limit is None else {'limit': c._cluster_cap._limit, 'stripes': None}
    return {
        'stored_value_limit': _declared_value_limit(c._stored_value_limit),
        'cluster_cap': cap_dict,
        'worker_snapshot_days': _td_days(c._worker_snapshots),
        'incident_record_days': _td_days(c._incident_records),
        'request_record_days': _td_days(c._repeat_records),
        'batches_at_once': c._batches_at_once,
        'lock_entries_for_other_apps': c._lock_entries_for_other_apps,
        'suspected_tasks': c._suspected_tasks.value,
        'site': _site_of(c),
    }


def _queue_declaration(queue: Queue) -> BridgeDict:
    """A queue as the definitions declare it: its priority and its cap as given (the check of the core refuses a number
    outside its bound). A Python cap names no stripes: the permit pool has the default stripes."""
    limit = queue._cap._limit
    return {
        'name': queue.name,
        'priority': queue._priority,
        'cap': None if limit is None else {'limit': limit, 'stripes': None},
        'site': _site_of(queue),
    }


def _queue_declarations(definitions: Definitions) -> list[BridgeDict]:
    """The queues that the tasks and the workflows of `definitions` name: each distinct declaration once, in the order
    of first use. Two identical declarations are one entry; two declarations of one name with other settings are two
    entries, and the check of the core reports the name (`QUEUE_NAME_REPEATED`). Pure."""
    from perennial._definitions import Task

    queues: list[Queue] = [t._execution.queue for t in definitions._tasks if isinstance(t, Task)]
    # SAFETY: `AnyWorkflow` has one subclass, `_WorkflowBase`, whose subclasses are `DurableFunction` and `Graph`; `WorkflowDefinition` is that union.
    queues.extend(cast('WorkflowDefinition', wf)._execution.queue for wf in definitions._workflows)
    distinct: list[BridgeDict] = []
    # The facts of `_queue_declaration` but the site: two queues with equal facts are one declaration.
    seen: set[tuple[str, int, int | None]] = set()
    for queue in queues:
        key = (queue.name, queue._priority, queue._cap._limit)
        if key not in seen:
            seen.add(key)
            distinct.append(_queue_declaration(queue))
    return distinct


def _declared_retry(retry: Retry | None, is_set: bool) -> BridgeDict | None:
    """The declared retry policy for the core check: `None` when omitted, `{'kind': 'NONE'}` when explicitly set to
    `Retry.none()`, else the full retry declaration."""
    if not is_set:
        return None
    if retry is None or retry._kind == 'NONE':
        return {'kind': 'NONE'}
    return retry_declaration(retry)


def _declared_cancel_grace_micros(
    cancel_grace: timedelta | None,
    is_set: bool,
) -> int | None:
    """The declared `cancel_grace_micros` for the core check: `None` when omitted; the core applies the default for
    the execution mode and stop policy."""
    if not is_set or cancel_grace is None:
        return None
    return td_us(cancel_grace)


def _declared_on_stop_request(
    on_stop_request: OnStopRequest | None,
    is_set: bool,
) -> str:
    """The declared `on_stop_request` for the core check: `'NOT_SET'` when omitted."""
    if not is_set or on_stop_request is None:
        return 'NOT_SET'
    return on_stop_request.value


def _declared_output_limit(limit: OutputLimit | _NotSetType) -> dict[str, str | int] | None:
    """The declared `output_limit` for the core check: `None` when omitted; the core applies the default."""
    from perennial._definitions import _NotSetType

    if isinstance(limit, _NotSetType):
        return None
    if limit._limit is None:
        return {'kind': 'UNLIMITED'}
    return {'kind': 'AT_MOST', 'bytes': limit._limit}


def compile_app_definitions(
    definitions: Definitions,
) -> BridgeDict:
    """The definitions as the client declares them, for the check of the core: every number and every task option as
    given (the check owns each bound), the retry codes and the declared error codes with each task. Pure."""
    from perennial._definitions import (
        DatabaseStepTask,
        DurableFunction,
        Retention,
        RunLimit,
        Task,
        code_schedules_of,
        default_retention_of,
        retention_of,
    )

    default_retention = default_retention_of(definitions)
    ret_seen: set[tuple[str, str, int | None]] = set()
    retention_classes: list[BridgeDict] = []
    error_codes: list[str] = []
    error_code_sites: list[BridgeDict | None] = []
    run_limits: list[BridgeDict] = []
    tasks_list: list[BridgeDict] = []
    workflows_by_name: dict[str, _WorkflowDeclaration] = {}
    workflow_versions: list[BridgeDict] = []
    code_schedules: list[BridgeDict] = []

    def _add_ret(family: str, ret: Retention) -> None:
        key = (family, 'FOREVER' if ret._days is None else 'PERIOD', ret._days)
        if key not in ret_seen:
            ret_seen.add(key)
            entry = _retention_dict(ret)
            entry['family'] = family
            entry['site'] = _site_of(ret)
            retention_classes.append(entry)

    # SAFETY: `err_type` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `declared_error_classes`.
    def _add_error_codes(err_type: object) -> None:
        """Lists the code of each error class of one definition, one time for the app. Two classes of one definition
        with one code are two entries: a reader of the definition cannot tell them apart, so the core refuses the code
        (`ERROR_CODE_REPEATED`). Two definitions can each have a class with the code."""
        class_of_code: dict[str, type] = {}
        for cls in declared_error_classes(err_type):
            code = error_code_of(cls)
            if code is None or class_of_code.get(code) is cls:
                continue
            repeated_in_definition = code in class_of_code
            class_of_code.setdefault(code, cls)
            if repeated_in_definition or code not in error_codes:
                error_codes.append(code)
                error_code_sites.append(_class_site_of(cls))

    seen_run_limits: set[tuple[tuple[str, object], ...]] = set()

    def _add_run_limit(rl: RunLimit | KeyedRunLimit | None) -> None:
        """Lists the run limit declaration of `rl` once: two identical declarations are one entry; two declarations of
        one name with other settings (or another scope) are two entries, and the core reports the name
        (`RUN_LIMIT_NAME_REPEATED`)."""
        if rl is None:
            return
        if isinstance(rl, RunLimit):
            base, scope, key_field = rl, 'WHOLE_LIMIT', None
        else:
            base, scope, key_field = rl._limit, rl._scope, rl._field
        reuse = base._place_reuse_delay
        declaration: BridgeDict = {
            'name': base._name,
            'initial_max_open': base._initial_max_open,
            'place_reuse_delay_us': None if reuse is None else td_us(reuse._delay),
            'place_reuse_from': None if reuse is None else reuse._counts_from,
            'when_full': base._when_full.value,
            'key_field': key_field,
            'scope': scope,
            'site': _site_of(base),
        }
        key = tuple((k, v) for k, v in declaration.items() if k != 'site')
        if key not in seen_run_limits:
            seen_run_limits.add(key)
            run_limits.append(declaration)

    for t in definitions._tasks:
        if isinstance(t, Task):
            # SAFETY: the isinstance above narrows to `Task` with unknown type arguments; `Any` names them, and this code reads no type argument.
            typed_task = cast('Task[Any, Any, Any]', t)
            _add_ret('TASK', retention_of(typed_task, default_retention))
            _add_run_limit(t._run_limit)
            decl_codes = sorted(t._error_map.keys())
            _add_error_codes(t._err_type)
            tasks_list.append(
                {
                    'kind': 'QUEUED',
                    'name': t.name,
                    'queue_name': t._execution.queue.name if t._execution._queue_is_set else None,
                    'execution_mode': t._execution.kind.value,
                    'run_limit': _run_limit_binding(t._run_limit),
                    'timeout_micros': td_us(t._timeout),
                    'cancel_grace_micros': _declared_cancel_grace_micros(
                        t._execution._cancel_grace, t._execution._cancel_grace_is_set
                    ),
                    'on_stop_request': _declared_on_stop_request(
                        t._execution._on_stop_request, t._execution._on_stop_request_is_set
                    ),
                    'output_limit': _declared_output_limit(t._output_limit),
                    'retention': (
                        _retention_dict(t._retention) if isinstance(t._retention, Retention) else None
                    ),
                    'retry': _declared_retry(t._retry, t._retry_is_set),
                    'declared_error_codes': decl_codes,
                    'declared_error_code_sites': [
                        _class_site_of(t._error_map[code]) if code in t._error_map else None
                        for code in decl_codes
                    ],
                    'published_value_names': [p.name for p in t._published],
                    'published_value_sites': [_site_of(p) for p in t._published],
                    'site': _site_of(typed_task),
                }
            )
        elif isinstance(t, DatabaseStepTask):
            # SAFETY: the isinstance above narrows to `DatabaseStepTask` with unknown type arguments; `Any` names them, and this code reads no type argument.
            typed_database_step = cast('DatabaseStepTask[Any, Any, Any]', t)
            decl_codes = sorted(t._error_map.keys())
            _add_error_codes(t._err_type)
            tasks_list.append(
                {
                    'kind': 'DATABASE_STEP',
                    'name': t.name,
                    'timeout_micros': td_us(t._timeout),
                    'retry': _declared_retry(t._retry, t._retry_is_set),
                    'declared_error_codes': decl_codes,
                    'declared_error_code_sites': [
                        _class_site_of(t._error_map[code]) if code in t._error_map else None
                        for code in decl_codes
                    ],
                    'published_value_names': [],
                    'published_value_sites': [],
                    'site': _site_of(typed_database_step),
                }
            )

    for wf in definitions._workflows:
        # SAFETY: `AnyWorkflow` has one subclass, `_WorkflowBase`, whose subclasses are `DurableFunction` and `Graph`; `WorkflowDefinition` is that union.
        wf_impl = cast('WorkflowDefinition', wf)
        _add_ret('WORKFLOW', retention_of(wf_impl, default_retention))
        _add_run_limit(wf_impl._run_limit)
        _add_error_codes(wf_impl._err_type)
        form = 'DURABLE_FUNCTION' if isinstance(wf, DurableFunction) else 'GRAPH'
        sig_names = [_declared_signal(s, 'compile.signal').name for s in wf_impl._signals]
        declaration = workflows_by_name.setdefault(
            wf.name, _WorkflowDeclaration(name=wf.name, form=form, site=_site_of(wf_impl))
        )
        declaration.merge_version(
            [
                _SignalDeclaration(name, _declared_buffer_limit(s), signal_match_key_rule_of(s), _class_site_of(s))
                for name, s in zip(sig_names, wf_impl._signals, strict=True)
            ],
            [(p.name, p) for p in wf_impl._published],
        )

        ver_entry: BridgeDict = {
            'workflow_name': wf.name,
            'version': wf.version,
            'wake_up_queue': wf_impl._execution.queue.name if wf_impl._execution._queue_is_set else None,
            'wake_up_priority': wf_impl._execution.queue._priority if wf_impl._execution._queue_is_set else None,
            'execution_mode': wf_impl._execution.kind.value,
            'run_limit': _run_limit_binding(wf_impl._run_limit),
            'retention': _retention_dict(wf_impl._retention) if isinstance(wf_impl._retention, Retention) else None,
            'run_deadline_us': None if wf_impl._deadline._length is None else td_us(wf_impl._deadline._length),
            'form': form,
            'run_hooks': [_hook_target_dict(h) for h in wf_impl._end_hooks],
            'step_definitions': [_wait_target_dict(w) for w in wf_impl._other_targets],
            'signals': sig_names,
            'site': _site_of(wf_impl),
        }
        if isinstance(wf_impl, DurableFunction):
            ver_entry['max_steps_per_segment'] = wf_impl._max_steps_per_segment
            ver_entry['observed_definitions'] = [_wait_target_dict(w) for w in wf_impl._other_targets]
            ver_entry['sent_definitions'] = []
        else:
            ver_entry['check_input_count'] = len(wf_impl._check_inputs)
        workflow_versions.append(ver_entry)

    schedule_set = definitions._schedules
    for sched in code_schedules_of(definitions):
        code_schedule = _compile_code_schedule(sched, _add_ret, default_retention)
        if code_schedule is not None:
            code_schedules.append(code_schedule)

    ordered_errors = sorted(zip(error_codes, error_code_sites, strict=True), key=lambda entry: entry[0])
    app_defs: BridgeDict = {
        'queues': _queue_declarations(definitions),
        'retention_classes': retention_classes,
        'default_retention': (
            _retention_dict(definitions._default_retention)
            if isinstance(definitions._default_retention, Retention)
            else None
        ),
        'error_codes': [code for code, _ in ordered_errors],
        'error_code_sites': [site for _, site in ordered_errors],
        'run_limits': run_limits,
        'tasks': tasks_list,
        'workflows': [declaration.bridge_dict() for declaration in workflows_by_name.values()],
        'workflow_versions': workflow_versions,
        'schedule_set': (
            None
            if schedule_set is None
            else {'name': schedule_set._name, 'schedules': code_schedules, 'site': _site_of(schedule_set)}
        ),
        'cluster_settings': _compile_cluster_settings(definitions._cluster),
        'site': _site_of(definitions),
    }
    return app_defs


@dataclasses.dataclass(frozen=True, slots=True)
class _SignalDeclaration:
    """One declaration of a signal in a workflow, with the site of its class."""

    name: str
    buffer_limit: int
    match_key_rule: MatchKeyRule
    site: BridgeDict | None

    def facts(self) -> BridgeDict:
        """The facts that the bridge reads (`parse_workflow`). Two declarations with equal facts are one. Pure."""
        return {'name': self.name, 'buffer_limit': self.buffer_limit, 'match_key_rule': self.match_key_rule}


@dataclasses.dataclass(slots=True)
class _WorkflowDeclaration:
    """The one declaration of a workflow name, merged from its versions in the order of the definitions: the form of
    its first version, the signals and the published value names of all its versions (`merge_version`)."""

    name: str
    form: str
    site: BridgeDict | None = None
    signals: list[_SignalDeclaration] = dataclasses.field(default_factory=list[_SignalDeclaration])
    published_values: list[tuple[str, object]] = dataclasses.field(default_factory=list[tuple[str, object]])

    def merge_version(
        self,
        signals: list[_SignalDeclaration],
        published: list[tuple[str, object]],
    ) -> None:
        """Merges the signals and the published values of one version.

        - `signals`: each distinct declaration (`_SignalDeclaration.facts`) once, in the order of the versions. A name
          with two buffer limits or two match key rules is two entries, and the core reports
          `SIGNAL_BUFFER_LIMIT_CONFLICT` or `SIGNAL_MATCH_KEY_RULE_CONFLICT`.
        - `published`: a name is appended until the list holds it as many times as this version lists it. A
          version that lists a name twice gives two entries, and the core reports `PUBLISHED_VALUE_NAME_REPEATED`;
          two versions that list it once each give one entry.

        A version of another form is not merged into the form: the core reports `WORKFLOW_FORM_MISMATCH`. The client
        reports none of these codes itself. Effects: it changes this declaration only."""
        seen_signal_facts = {tuple(sorted(existing.facts().items())) for existing in self.signals}
        for signal in signals:
            facts = tuple(sorted(signal.facts().items()))
            if facts not in seen_signal_facts:
                seen_signal_facts.add(facts)
                self.signals.append(signal)
        for index, entry in enumerate(published):
            value_name = entry[0]
            times_in_version = sum(1 for name, _ in published[: index + 1] if name == value_name)
            if sum(1 for name, _ in self.published_values if name == value_name) < times_in_version:
                self.published_values.append(entry)

    def bridge_dict(self) -> BridgeDict:
        """The declaration as the bridge reads it (`parse_workflow`). Pure."""
        return {
            'name': self.name,
            'form': self.form,
            'signals': [signal.facts() for signal in self.signals],
            'signal_sites': [signal.site for signal in self.signals],
            'published_value_names': [name for name, _ in self.published_values],
            'published_value_sites': [_site_of(value) for _, value in self.published_values],
            'site': self.site,
        }


def _declared_buffer_limit(signal_cls: type[object]) -> int:
    """The buffer limit that `@perennial.signal` set. The spec has no default: a class without one is a defect."""
    limit = signal_buffer_limit_of(signal_cls)
    if limit is None:
        raise PerennialDefect('compile.signal', f'signal class {signal_cls.__name__} has no buffer limit from @perennial.signal')
    return limit


def _compile_code_schedule(
    sched: Schedule,
    add_ret: Callable[[str, Retention], None],
    default_retention: Retention,
) -> BridgeDict | None:
    """The code schedule for the core, or `None` for a schedule whose input does not encode.

    Such a schedule is not compiled: the read of the definitions reports `SCHEDULE_INPUT_DOES_NOT_FIT`, and `create`
    and `check` refuse on it. No input is made up. A database step has no retention of its own: the schedule that names
    one takes the `default_retention` of the definitions (the core refuses that target, `SCHEDULE_TARGET_NOT_QUEUED_TASK`,
    and the wire needs a retention).
    """
    from perennial._definitions import DatabaseStepTask, Task, retention_of

    target: Any = sched._target  # `Any`: a caller can pass a database step; the core refuses it below
    if sched._retention is not None:
        ret = sched._retention
    elif isinstance(target, DatabaseStepTask):
        ret = default_retention
    else:
        ret = retention_of(target, default_retention)
    if isinstance(target, (Task, DatabaseStepTask)):
        add_ret('TASK', ret)
        target_dict: BridgeDict = {
            'kind': 'TASK',
            'task_name': target.name,
            'priority': sched._priority,
            'deadline_after_us': None if sched._start_within is None else td_us(sched._start_within),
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
        'site': _site_of(sched),
    }


# SAFETY: a task body has the signature `(Attempt, In) -> Result | Awaitable[Result]` and `In` and the result differ per task, so no `Callable` form names them; `inspect.iscoroutinefunction` and the compiled type plans then tell the call apart.
def wrap_task_body(
    task: Task[Any, Any, Any], *, stand_in: Callable[..., Any] | None = None, text_limit: int = STORED_VALUE_MAXIMUM
) -> tuple[Callable[..., Any], bool]:
    """Wrap a Python task body (or TestRuntime stand-in) for `bridge/src/app_code.rs`. `text_limit`: the most bytes of the
    JSON text of its result. It is not the limit that the app declares: the limit that the cluster registered judges the
    value, and only the core knows it."""
    from perennial._blocking import Attempt
    from perennial._context import AsyncAttempt

    fn = stand_in if stand_in is not None else task._body
    is_async = inspect.iscoroutinefunction(fn)
    in_tp = task._input_type
    ok_tp = task._ok_type
    in_plan: _core.TypePlan | None = None
    ok_plan: _core.TypePlan | None = None

    if is_async:

        async def _async_runner(core_attempt: _core.CoreAttempt, raw_input: bytes) -> BridgeDict:
            nonlocal in_plan, ok_plan
            ledger, token = begin_ledger()
            step = _RunnerStep.BEFORE_BODY
            try:
                if in_plan is None:
                    in_plan = plan_of(in_tp)
                decoded_in = await in_turns(decode_plan_bytes_in_pieces(in_plan, raw_input), None)
                if isinstance(decoded_in, Err):
                    return _stored_input_unreadable_end(decoded_in.error)
                step = _RunnerStep.BODY
                try:
                    res = await fn(AsyncAttempt(core_attempt), decoded_in.value)
                finally:
                    # Before the coroutine ends: a wait that the body left open is then no work that the attempt waits for.
                    core_attempt.end_stop_waits()
                step = _RunnerStep.AFTER_BODY
                if _was_stopped_first(core_attempt, res):
                    return {'kind': 'STOP_REQUESTED'}
                if ok_plan is None:
                    ok_plan = plan_of(ok_tp)
                step = _RunnerStep.ENCODE
                return await in_later_turns(
                    _task_end_in_pieces(res, ledger, ok_tp, WalkWork(limit=text_limit), ok_plan), core_attempt
                )
            except (Exception, KeyboardInterrupt, SystemExit) as exc:
                return _raised_end(step, task_body(core_attempt), exc)
            finally:
                end_ledger(token)

        return _async_runner, False

    def _sync_runner(core_attempt: _core.CoreAttempt, raw_input: bytes) -> BridgeDict:
        nonlocal in_plan, ok_plan
        ledger, token = begin_ledger()
        step = _RunnerStep.BEFORE_BODY
        try:
            if in_plan is None:
                in_plan = plan_of(in_tp)
            ok_in, val_in = in_plan.decode_bytes(raw_input)
            if not ok_in:
                # SAFETY: `TypePlan.decode_bytes` returns `(False, DecodeFailure)` on refusal.
                return _stored_input_unreadable_end(cast('DecodeFailure', val_in))
            step = _RunnerStep.BODY
            res = fn(Attempt(core_attempt), val_in)
            step = _RunnerStep.AFTER_BODY
            if _was_stopped_first(core_attempt, res):
                return {'kind': 'STOP_REQUESTED'}
            if ok_plan is None:
                ok_plan = plan_of(ok_tp)
            step = _RunnerStep.ENCODE
            return at_once(
                _task_end_in_pieces(res, ledger, ok_tp, WalkWork(limit=text_limit), ok_plan), core_attempt
            )
        except (Exception, KeyboardInterrupt, SystemExit) as exc:
            return _raised_end(step, task_body(core_attempt), exc)
        finally:
            end_ledger(token)

    return _sync_runner, True


# SAFETY: a database step body has the signature `(CallerTransaction, In) -> Result | Awaitable[Result]` and `In` and the result differ per task, so no `Callable` form names them.
def wrap_database_step_body(
    task: DatabaseStepTask[Any, Any, Any], *, stand_in: Callable[..., Any] | None = None, text_limit: int = STORED_VALUE_MAXIMUM
) -> tuple[Callable[..., Any], bool]:
    """Wrap a Python `DatabaseStepTask` body (or TestRuntime stand-in) for `bridge/src/app_code.rs`. `text_limit`: as in
    `wrap_task_body`."""
    from perennial._app import AsyncCallerTransaction
    from perennial._blocking import CallerTransaction

    fn = stand_in if stand_in is not None else task._body
    is_async = inspect.iscoroutinefunction(fn)
    in_tp = task._input_type
    ok_tp = task._ok_type
    in_plan: _core.TypePlan | None = None
    ok_plan: _core.TypePlan | None = None

    if is_async:

        async def _async_runner(core_tx: _core.CoreStepTx, raw_input: bytes) -> BridgeDict:
            nonlocal in_plan, ok_plan
            ledger, token = begin_ledger()
            step = _RunnerStep.BEFORE_BODY
            try:
                if in_plan is None:
                    in_plan = plan_of(in_tp)
                decoded_in = await in_turns(decode_plan_bytes_in_pieces(in_plan, raw_input), None)
                if isinstance(decoded_in, Err):
                    return _stored_input_unreadable_end(decoded_in.error)
                work = StepWork(core_tx)
                tx = AsyncCallerTransaction._for_database_step(AsyncStepConnection(work), work)
                step = _RunnerStep.BODY
                try:
                    res = await fn(tx, decoded_in.value)
                finally:
                    await work.end()
                step = _RunnerStep.AFTER_BODY
                if ok_plan is None:
                    ok_plan = plan_of(ok_tp)
                step = _RunnerStep.ENCODE
                # The transaction of the step is open: this work waits for no other body.
                return await in_turns(
                    _task_end_in_pieces(res, ledger, ok_tp, WalkWork(limit=text_limit), ok_plan), None
                )
            except (Exception, KeyboardInterrupt, SystemExit) as exc:
                return _raised_end(step, AppCode(f'the body of the database step task {task.name!r}'), exc)
            finally:
                end_ledger(token)

        return _async_runner, False

    def _sync_runner(core_tx: _core.CoreStepTx, raw_input: bytes) -> BridgeDict:
        nonlocal in_plan, ok_plan
        ledger, token = begin_ledger()
        step = _RunnerStep.BEFORE_BODY
        try:
            if in_plan is None:
                in_plan = plan_of(in_tp)
            ok_in, val_in = in_plan.decode_bytes(raw_input)
            if not ok_in:
                # SAFETY: `TypePlan.decode_bytes` returns `(False, DecodeFailure)` on refusal.
                return _stored_input_unreadable_end(cast('DecodeFailure', val_in))
            tx = CallerTransaction._for_database_step(StepConnection(core_tx), core_tx)
            step = _RunnerStep.BODY
            res = fn(tx, val_in)
            step = _RunnerStep.AFTER_BODY
            if ok_plan is None:
                ok_plan = plan_of(ok_tp)
            step = _RunnerStep.ENCODE
            return at_once(_task_end_in_pieces(res, ledger, ok_tp, WalkWork(limit=text_limit), ok_plan), None)
        except (Exception, KeyboardInterrupt, SystemExit) as exc:
            return _raised_end(step, AppCode(f'the body of the database step task {task.name!r}'), exc)
        finally:
            end_ledger(token)

    return _sync_runner, True


class _RunnerStep(Enum):
    """The part of the wrapper of a body that runs. A raise ends the attempt by the part that raised (`_raised_end`)."""

    BEFORE_BODY = 'the wrapper before the body'
    BODY = 'the body'
    AFTER_BODY = 'the wrapper after the body returned'
    ENCODE = 'the encode of the returned value'


def _raised_end(step: _RunnerStep, code: AppCode, exc: BaseException) -> BridgeDict:
    """The end of a body whose wrapper met `exc` in `step`: the raise of the body ends it unhandled; a raise in the encode
    of the returned value, which runs code of the app, ends it `RESULT_ENCODE_RAISED`; a raise in the wrapper itself is a
    defect of the client. Effects: one ERROR log record that names `code`."""
    log_raised(code, exc)
    text = exception_end_text(exc)
    match step:
        case _RunnerStep.BODY:
            return {'kind': 'UNHANDLED', 'message': text}
        case _RunnerStep.ENCODE:
            return {'kind': 'ENCODE_RAISED', 'message': f'{step.value} raised {text}'}
        case _RunnerStep.BEFORE_BODY | _RunnerStep.AFTER_BODY:
            return {'kind': 'CLIENT_DEFECT', 'message': f'{step.value} raised {text}'}
        case _:
            assert_never(step)


def _built_in_failure_end(code: BuiltInCode, message: str) -> BridgeDict:
    """The end of a body with a built-in failure code and a message. No value is stored."""
    return {'kind': 'DECLARED_ERROR', 'error_code': code.value, 'error_message': message, 'error_data': None}


def _code_of_encode_failure(failure: EncodeFailure | DecodeFailure) -> BuiltInCode:
    """The code of a body whose returned value, or the data of whose declared error, does not encode."""
    return BuiltInCode.RETURN_VALUE_NOT_STORABLE if has_no_stored_form(failure) else BuiltInCode.RETURN_TYPE_MISMATCH


def _stored_input_unreadable_end(failure: DecodeFailure) -> BridgeDict:
    """The end of an attempt whose stored input does not decode into the input type. No body runs."""
    return _built_in_failure_end(
        BuiltInCode.STORED_INPUT_UNREADABLE, f'the stored input does not read as the input type: {failure.message}'
    )


# SAFETY: `res` is what a user body returned, of any type: the function reads only its class.
def _was_stopped_first(core_attempt: _core.CoreAttempt, res: object) -> bool:
    """Tells the core that the body returned `res`, and answers whether the deadline or a stop came before the return: then the
    core drops what the body returned, and nothing is encoded.

    The return fixes the end, so the core learns of it before the encode: a deadline that passes while the value is encoded does
    not end the attempt. `StopRequested` answers a stop request that the run holds; to announce it as a return would close that
    request.
    """
    return not isinstance(res, StopRequested) and core_attempt.enter_end_path() == 'ALREADY_STOPPED'


# SAFETY: `res` is what a user body returned, of any type; `judge_body_end` and the isinstance checks of `_task_result_in_pieces` test it before use, and `ok_tp` is a type form read by `plan_of`.
def _task_end_in_pieces(
    res: object,
    ledger: LookedAtLedger,
    ok_tp: object,
    work: WalkWork,
    ok_plan: _core.TypePlan | None = None,
) -> Pieces[BridgeDict]:
    """The end of a task body: the result, or the end that the core builds for a failed outcome that the body left
    unlooked at (`UNHANDLED_FAILED_OUTCOME`, `UNHANDLED_MAYBE_OUTCOME` for a Maybe) or returned
    (`FAILED_OUTCOME_RETURNED`). The client names the call and the outcome. The core builds the code and the message.
    """
    match judge_body_end(res, ledger):
        case UnhandledMaybeOutcome(call=call, outcome_type=outcome_type):
            return {'kind': 'UNHANDLED_MAYBE_OUTCOME', 'call': call, 'outcome': outcome_type}
        case UnhandledFailedOutcome(call=call, outcome_type=outcome_type):
            return {'kind': 'UNHANDLED_FAILED_OUTCOME', 'call': call, 'outcome': outcome_type}
        case FailedOutcomeReturned() as returned:
            return returned_outcome_end(res, returned)
        case BodyEndClean():
            return (yield from _task_result_in_pieces(res, ok_tp, work, ok_plan))


# SAFETY: `res` is what a user body returned, of any type; the isinstance checks below test it before use, and `ok_tp` is a type form read by `plan_of`.
def _task_result_in_pieces(
    res: object,
    ok_tp: object,
    work: WalkWork,
    ok_plan: _core.TypePlan | None = None,
) -> Pieces[BridgeDict]:
    """The end of a body that returned `res`.

    `Ok(value)`: the value must encode and fit the declared type in one native pass, or the end is
    `RETURN_VALUE_NOT_STORABLE` or `RETURN_TYPE_MISMATCH` and nothing is stored. A value whose text passes the limit of `work`
    is not encoded to its end: the end is `RESULT_TOO_LARGE`. A value that reads back as another one ends
    `RESULT_DOES_NOT_READ_BACK`, and so does the data of an error. `Err(error)`: a declared error whose data must encode.
    Anything else is `RETURN_NOT_A_TASK_RESULT`.
    """
    if isinstance(res, Ok):
        plan = plan_of(ok_tp) if ok_plan is None else ok_plan
        # SAFETY: the isinstance above makes `res` an `Ok` with unknown type argument; the compiled plan takes any value.
        encoded = yield from encode_plan_output_in_pieces(plan, cast('Ok[object]', res).value, limit=work.limit)
        if isinstance(encoded, Ok):
            if read_can_differ(ok_tp):
                written = encoded.value.to_bytes()
                read_back = yield from decode_plan_bytes_in_pieces(plan, written)
                if isinstance(read_back, Err):
                    return _built_in_failure_end(
                        BuiltInCode.RETURN_TYPE_MISMATCH,
                        f'the return value does not fit the declared type: {read_back.error.message}',
                    )
                difference = yield from difference_after_read_in_pieces(written, read_back.value, ok_tp)
                if difference is not None:
                    return _built_in_failure_end(
                        BuiltInCode.RESULT_DOES_NOT_READ_BACK,
                        f'the return value does not read back as it was returned: {difference.message}',
                    )
            return {'kind': 'OK', 'output': encoded.value}
        phase, failure = encoded.error
        if phase == 'over_bound':
            if isinstance(failure, TextAboveLimit):
                return _built_in_failure_end(BuiltInCode.RESULT_TOO_LARGE, failure.message)
            if isinstance(failure, AboveStoredMaximum):
                return _result_too_large('the return value', failure)
        if phase == 'encode':
            return _built_in_failure_end(
                _code_of_encode_failure(failure), f'the return value cannot be encoded: {failure.message}'
            )
        return _built_in_failure_end(
            BuiltInCode.RETURN_TYPE_MISMATCH,
            f'the return value does not fit the declared type: {failure.message}',
        )
    if isinstance(res, Err):
        # SAFETY: the isinstance above makes `res` an `Err` with unknown type argument; `declared_error_payload_in_pieces` takes the error as `object`.
        payload = yield from declared_error_payload_in_pieces(cast('Err[object]', res).error, work)
        if isinstance(payload, Err):
            if isinstance(payload.error, (AboveStoredMaximum, TextAboveLimit)):
                return _result_too_large('the data of the declared error', payload.error)
            return _built_in_failure_end(
                _code_of_encode_failure(payload.error),
                f'the data of the declared error cannot be encoded: {payload.error.message}',
            )
        code, msg, data_bytes = payload.value
        # SAFETY: as above: the declared error is taken as `object`.
        changed = yield from error_difference_after_read_in_pieces(cast('Err[object]', res).error, data_bytes)
        if changed is not None:
            return _built_in_failure_end(
                BuiltInCode.RESULT_DOES_NOT_READ_BACK,
                f'the data of the declared error does not read back as it was returned: {changed.message}',
            )
        return {'kind': 'DECLARED_ERROR', 'error_code': code, 'error_message': msg, 'error_data': data_bytes}
    if isinstance(res, StopRequested):
        return {'kind': 'STOP_REQUESTED'}
    return _built_in_failure_end(
        BuiltInCode.RETURN_NOT_A_TASK_RESULT, f'the body returned {type(res).__name__}, not Ok or Err'
    )


def _result_too_large(what: str, failure: AboveStoredMaximum | TextAboveLimit) -> BridgeDict:
    """The end of a body whose value is over the stored value bound: nothing of it is sent."""
    return _built_in_failure_end(BuiltInCode.RESULT_TOO_LARGE, f'{what}: {failure.message}')


def _wrap_graph_builder(wf: Graph[Any, Any]) -> Callable[[str, int, bytes, BridgeDict, BridgeDict], BridgeDict]:
    """The runner of a graph builder for `bridge/src/app_code.rs`: it takes the stored input and the two origins of the
    run. It answers the blueprint text (`BLUEPRINT`), or `INPUT_UNREADABLE` for a stored input that does not decode into
    the input type; then no builder code runs. An exception of the builder code goes through. A node input that does not
    fit the declared input type is a defect of the builder, and nothing of the graph is stored."""
    from perennial._context import GraphBuilder

    in_plan: _core.TypePlan | None = None

    def _run_builder(
        _name: str, _version: int, raw_input: bytes, origin: BridgeDict, root_origin: BridgeDict
    ) -> BridgeDict:
        nonlocal in_plan
        if in_plan is None:
            in_plan = plan_of(wf._input_type)
        ok_in, val_in = in_plan.decode_bytes(raw_input)
        if not ok_in:
            # SAFETY: `TypePlan.decode_bytes` returns `(False, DecodeFailure)` on refusal.
            failure = cast('DecodeFailure', val_in)
            return {
                'kind': 'INPUT_UNREADABLE',
                'declared_type': type_text(wf._input_type),
                'cause': failure.message,
            }
        state = GraphBuildState(
            origin=decode_origin_dict(origin),
            root_origin=decode_origin_dict(root_origin),
            collect_sites=False,
        )
        try:
            end_obj = wf._builder(GraphBuilder(state), val_in)
        except (Exception, KeyboardInterrupt, SystemExit) as exc:
            log_raised(AppCode(f'the builder of the graph {wf.name!r}'), exc)
            raise
        misfit = first_misfit_of_a_node_input(state.node_targets)
        if misfit is not None:
            raise PerennialDefect('GraphBuilder', misfit)
        return {'kind': 'BLUEPRINT', 'text': state.to_blueprint_json(end_obj)}

    return _run_builder


# SAFETY: `tp` is the declared type of a task or workflow value, in any annotation form; `plan_of` compiles it once and refuses one it cannot read.
def _make_value_checker(tp: object) -> Callable[[bytes], str | None]:
    plan: _core.TypePlan | None = None

    def _check(raw: bytes) -> str | None:
        nonlocal plan
        if plan is None:
            plan = plan_of(tp)
        ok, payload = plan.decode_bytes(raw)
        if not ok:
            # SAFETY: `TypePlan.decode_bytes` returns `(False, DecodeFailure)` on refusal.
            return cast('DecodeFailure', payload).message
        return None

    return _check


def _wait_on_child_loop(awaitable: Awaitable[None], event_loop: asyncio.AbstractEventLoop | None) -> None:
    """Run what a `def` start hook returned on the event loop of the task bodies, and wait for its end on this thread.

    What the hook makes for its loop (a client, a lock) then belongs to the loop of the bodies. Raises what the awaitable
    raises. It has no bound of its own: the core ends the child when the hook passes its `max_duration`.
    """
    if event_loop is None:
        raise PerennialDefect('worker.child_process_start', 'a start hook ran in a process that has no event loop for task bodies')

    async def _awaited() -> None:
        await awaitable

    asyncio.run_coroutine_threadsafe(_awaited(), event_loop).result()


def compile_app_code(
    definitions: Definitions,
    *,
    worker: Worker | None = None,
    value_codec: ValueCodec | None = None,
    event_loop: asyncio.AbstractEventLoop | None = None,
    body_scans: list[DurableBodyScan] | None = None,
) -> BridgeDict:
    """Compile Python task/db-step/workflow bodies, value checks, hooks, and codec for `parse_app_code`.

    A task name of one kind is one body: the first queued task (database step task) of a name gives the body and the
    value checks of the name, and a later one of the same kind and name gives none. The check of the core reports the
    repeated name (`TASK_NAME_REPEATED`), and each declaration of the name has a body of its kind, so the repeat is its
    one problem."""
    from perennial._definitions import AnyWorkflow, DatabaseStepTask, DurableFunction, Graph, Task
    from perennial.core.client_checks.durable_scan import scan_durable_body

    tasks_map: dict[str, BridgeDict] = {}
    db_steps_map: dict[str, BridgeDict] = {}
    durable_list: list[BridgeDict] = []
    graph_list: list[BridgeDict] = []
    value_types: list[BridgeDict] = []
    # SAFETY: a value is the declared output type of a task (any typing form); it goes unchanged to `_make_value_checker`, which builds the decoder of that type.
    task_outcome_types: dict[str, object] = {}

    for t in definitions._tasks:
        if isinstance(t, Task):
            # SAFETY: the isinstance above narrows to `Task` with unknown type arguments; `Any` names them, and this code reads no type argument.
            t_impl = cast('Task[Any, Any, Any]', t)
            task_outcome_types.setdefault(t_impl.name, t_impl._ok_type)
            if t_impl.name in tasks_map:
                continue
            runner, is_blocking = wrap_task_body(t_impl)
            tasks_map[t_impl.name] = {'is_blocking': is_blocking, 'body': runner}
            value_types.append({'kind': 'TASK_INPUT', 'name': t_impl.name, 'check': _make_value_checker(t_impl._input_type)})
            value_types.append({'kind': 'TASK_OUTCOME', 'name': t_impl.name, 'check': _make_value_checker(t_impl._ok_type)})
        elif isinstance(t, DatabaseStepTask):
            # SAFETY: the isinstance above narrows to `DatabaseStepTask` with unknown type arguments; `Any` names them, and this code reads no type argument.
            db_impl = cast('DatabaseStepTask[Any, Any, Any]', t)
            task_outcome_types.setdefault(db_impl.name, db_impl._ok_type)
            if db_impl.name in db_steps_map:
                continue
            runner, is_blocking = wrap_database_step_body(db_impl)
            db_steps_map[db_impl.name] = {'is_blocking': is_blocking, 'body': runner}
            value_types.append({'kind': 'TASK_INPUT', 'name': db_impl.name, 'check': _make_value_checker(db_impl._input_type)})
            value_types.append({'kind': 'TASK_OUTCOME', 'name': db_impl.name, 'check': _make_value_checker(db_impl._ok_type)})

    scans_by_key: dict[tuple[str, int], DurableBodyScan] = (
        {(scan['workflow_name'], scan['version']): scan for scan in body_scans} if body_scans is not None else {}
    )
    seen_wf_keys: set[tuple[str, int]] = set()
    for wf in definitions._workflows:
        wf_key = (wf.name, wf.version)
        if wf_key in seen_wf_keys:
            continue
        seen_wf_keys.add(wf_key)
        # SAFETY: `AnyWorkflow` has one subclass, `_WorkflowBase`, whose subclasses are `DurableFunction` and `Graph`; `WorkflowDefinition` is that union.
        wf_impl = cast('WorkflowDefinition', wf)
        value_types.append(
            {'kind': 'WORKFLOW_INPUT', 'name': wf.name, 'version': wf.version, 'check': _make_value_checker(wf_impl._input_type)}
        )
        value_types.append(
            {'kind': 'WORKFLOW_OUTCOME', 'name': wf.name, 'version': wf.version, 'check': _make_value_checker(wf_impl._ok_type)}
        )
        if isinstance(wf, DurableFunction):
            # SAFETY: the isinstance above narrows to `DurableFunction` with unknown type arguments; `Any` names them, and this code reads no type argument.
            df_impl = cast('DurableFunction[Any, Any, Any]', wf)
            wrap_body = wrap_async_durable_body if df_impl._is_async else wrap_blocking_durable_body
            durable_list.append(
                {
                    'workflow_name': wf.name,
                    'version': wf.version,
                    'is_blocking': not df_impl._is_async,
                    'body': wrap_body(df_impl, value_codec=value_codec),
                }
            )
            scan = scans_by_key.get(wf_key)
            if scan is None:
                scan, _scan_problems = scan_durable_body(df_impl)
            step_candidates: list[tuple[str, str]] = [(item['kind'], item['name']) for item in scan['step_calls']]
            step_candidates.extend(('TASK', name) for name in scan['inline_step_tasks'])
            step_candidates.extend(
                ('WORKFLOW' if isinstance(target, AnyWorkflow) else 'TASK', target.name) for target in df_impl._other_targets
            )
            seen_steps: set[str] = set()
            for kind, name in step_candidates:
                if kind != 'TASK' or name in seen_steps or name not in task_outcome_types:
                    continue
                seen_steps.add(name)
                value_types.append(
                    {
                        'kind': 'DURABLE_STEP_OUTCOME',
                        'name': wf.name,
                        'version': wf.version,
                        'step': name,
                        'check': _make_value_checker(task_outcome_types[name]),
                    }
                )
        elif isinstance(wf, Graph):
            # SAFETY: the isinstance above narrows to `Graph` with unknown type arguments; `Any` names them, and this code reads no type argument.
            gr_impl = cast('Graph[Any, Any]', wf)
            graph_list.append(
                {
                    'workflow_name': wf.name,
                    'version': wf.version,
                    'builder': _wrap_graph_builder(gr_impl),
                }
            )

    child_start: list[BridgeDict] = []
    if worker is not None and worker._child_process_start is not None:
        hook_fn = worker._child_process_start._function
        if inspect.iscoroutinefunction(hook_fn):

            async def _async_hook(_kind: str) -> None:
                await hook_fn()
                if event_loop is not None:
                    wrap_those_of_the_start_hook(event_loop)

            child_start.append({'name': 'child_process_start', 'is_blocking': False, 'hook': _async_hook})
        else:

            def _sync_hook(_kind: str) -> None:
                returned = hook_fn()
                if inspect.isawaitable(returned):
                    _wait_on_child_loop(returned, event_loop)
                if event_loop is not None:
                    wrap_those_of_the_start_hook(event_loop)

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


def _idle_close(idle_close: IdleClose) -> BridgeDict:
    match idle_close._wait:
        case None:
            return {'kind': 'NEVER'}
        case timedelta() as wait:
            return {'kind': 'AFTER', 'wait_us': td_us(wait)}


def compile_database_config(db: Database) -> BridgeDict:
    return {
        'url': db._url,
        'pooler_session_url': db._pooler_session_url,
        'pool_size': db._pool_size,
        'acquire_timeout_us': td_us(db._acquire_timeout),
        'recycle_after_us': td_us(db._recycle_after),
        'close_idle_after': _idle_close(db._close_idle_after),
        'tcp_user_timeout_us': td_us(db._tcp_user_timeout),
        'log_statements': db._log_statements,
    }


def _child_launch(child_args: list[str], preload_args: list[str] | None, child_preload: ChildPreload) -> BridgeDict:
    """The launch of the children: their own command, and the command of the preload process that forks them on Linux.
    The core starts no preload process on another platform."""
    from perennial._app import ChildPreload

    match child_preload:
        case ChildPreload.NO_PRELOAD:
            preload = None
        case ChildPreload.LIBRARY | ChildPreload.APP:
            preload = (
                None
                if preload_args is None
                else {'imports': child_preload.value, 'command': {'program': sys.executable, 'args': preload_args}}
            )
        case _ as unreachable:
            assert_never(unreachable)
    return {
        'command': {'program': sys.executable, 'args': child_args},
        'preload': preload,
        'log_level': 'INFO',
    }


def _default_child_launch(child_preload: ChildPreload) -> BridgeDict:
    """A worker started by `perennial worker <app>` (it keeps the locator) starts children of the locator. Any other
    worker starts each child as its own command line again (`child_entry`). An entry that cannot be run again gets the
    locator program here; `serve()` refuses that entry before any child starts."""
    app_locator = app_locator_of_this_process()
    if app_locator:
        before = [*interpreter_options(list(sys.orig_argv)), *words_before_the_module()]
        return _child_launch(
            [*before, 'perennial.core.worker.child_main', '--app', app_locator],
            [*before, PRELOAD_MODULE, LOCATOR_KIND, app_locator],
            child_preload,
        )
    entry = read_worker_entry(list(sys.orig_argv), interactive=bool(sys.flags.interactive))
    rerun = launch_arguments(entry)
    if rerun is None:
        return _child_launch(['-m', 'perennial.core.worker.child_main'], None, child_preload)
    return _child_launch(rerun.child, rerun.preload, child_preload)


def compile_client_config(
    *,
    database: Database,
    worker: Worker | None,
    scheduler: Scheduler | None,
    app_databases: tuple[AppDatabase, ...],
    telemetry: Telemetry,
    refuse_sends_and_starts: bool,
    give_up_after: timedelta | None = None,
) -> BridgeDict:
    from perennial._app import ChildPreload, LogFormat, ParentCpu

    app_dbs: dict[str, BridgeDict] = {}
    for adb in app_databases:
        rw = adb._relay_wake
        if rw._kind == 'LISTEN_ON_DATABASE_URL':
            rw_dict: dict[str, str | int | None] = {'kind': 'LISTEN_ON_DATABASE_URL'}
        elif rw._kind == 'LISTEN_ON_SESSION_URL':
            rw_dict = {'kind': 'LISTEN_ON_SESSION_URL', 'session_url': rw._session_url}
        else:
            if rw._every is None:
                raise PerennialDefect('compile.relay_wake', f'a poll relay wake of the app database {adb._name} has no interval')
            rw_dict = {'kind': 'POLL', 'every_micros': td_us(rw._every)}
        app_dbs[adb._name] = {
            'kind': 'SEPARATE',
            'url': adb._url,
            'schema': adb._schema,
            'relay_wake': rw_dict,
        }

    worker_dict: BridgeDict | None = None
    if worker is not None:
        # SAFETY: `_parent_cpu` is typed `ParentCpu`, but an untyped caller can pass any value; the bound check refuses a value outside the enum, so the config carries the value as it was given.
        parent_cpu = cast('object', worker._parent_cpu)
        # SAFETY: as for `_parent_cpu`. The bound check reads `child_preload`; the core reads its effect in `launch`.
        child_preload = cast('object', worker._child_preload)
        worker_dict = {
            'name': worker._name,
            'launch': _default_child_launch(
                child_preload if isinstance(child_preload, ChildPreload) else ChildPreload.LIBRARY
            ),
            'child_preload': child_preload.value if isinstance(child_preload, ChildPreload) else child_preload,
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
            'parent_cpu': parent_cpu.value if isinstance(parent_cpu, ParentCpu) else parent_cpu,
        }

    sched_dict = None if scheduler is None else {'check_interval_us': td_us(scheduler._check_interval)}
    # SAFETY: `_logs` is typed `LogFormat`, but an untyped caller can pass any value; the bound check refuses a value outside the enum, so the config carries the value as it was given.
    logs = cast('object', telemetry._logs)
    endpoint = telemetry._metrics
    metrics: MetricsEndpointWire | None = None if endpoint is None else {'port': endpoint._port, 'host': endpoint._host}
    tel_dict: BridgeDict = {
        'logs': logs.value if isinstance(logs, LogFormat) else logs,
        'metrics': metrics,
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
        'sites': {
            'database': _site_of(database),
            'worker': None if worker is None else _site_of(worker),
            'scheduler': None if scheduler is None else _site_of(scheduler),
            'telemetry': _site_of(telemetry),
            'codec': None,
            'app_databases': {adb._name: _site_of(adb) for adb in app_databases},
        },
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


def _version_entries(app_defs: BridgeDict) -> list[BridgeDict]:
    """The `workflow_versions` list that `compile_app_definitions` put in `app_defs`."""
    # SAFETY: `compile_app_definitions` builds `workflow_versions` as the list of the version entries (`BridgeDict`).
    return cast('list[BridgeDict]', app_defs['workflow_versions'])


def _wait_targets_of(entry: BridgeDict, key: str) -> list[dict[str, str]]:
    """A list of `{kind, name}` wait targets of a version entry: `step_definitions`, `observed_definitions` or
    `sent_definitions`."""
    # SAFETY: `compile_app_definitions` sets these keys of an entry to lists of `_wait_target_dict` results.
    return cast('list[dict[str, str]]', entry[key])


def _version_key(entry: BridgeDict) -> tuple[str, int]:
    """The `(workflow_name, version)` of a version entry."""
    # SAFETY: `compile_app_definitions` sets `workflow_name` to a `str` and `version` to an `int` in each entry.
    return (cast('str', entry['workflow_name']), cast('int', entry['version']))


def _blueprint_targets(raw_json: str, key: tuple[str, int]) -> list[tuple[str, str]]:
    """The tasks and the child workflows that the nodes of a blueprint name. A missing core member is a defect."""
    subject = f'graph {key[0]} v{key[1]}'
    try:
        parsed = json.loads(raw_json)
    except json.JSONDecodeError as error:
        raise PerennialDefect(subject, f'the blueprint JSON that the core returned is not JSON: {error}') from error
    if not isinstance(parsed, dict):
        raise PerennialDefect(subject, f'core fact broken: the blueprint JSON is {type(parsed).__name__}, not an object')
    # SAFETY: the isinstance above proves a dict; the keys of a JSON object are text.
    raw_nodes = required_field(cast('Mapping[str, object]', parsed), 'nodes', subject)
    if not isinstance(raw_nodes, list):
        raise PerennialDefect(subject, f'core fact broken: the blueprint member nodes is {type(raw_nodes).__name__}, not a list')
    found_targets: list[tuple[str, str]] = []
    # SAFETY: the isinstance above proves a list.
    for raw_node in cast('list[object]', raw_nodes):
        if not isinstance(raw_node, dict):
            raise PerennialDefect(subject, f'core fact broken: a blueprint node is {type(raw_node).__name__}, not an object')
        # SAFETY: the isinstance above proves a dict; the keys of a JSON object are text.
        raw_body = required_field(cast('Mapping[str, object]', raw_node), 'body', subject)
        if isinstance(raw_body, str):
            continue
        if not isinstance(raw_body, dict):
            raise PerennialDefect(subject, f'core fact broken: a blueprint node body is {type(raw_body).__name__}, neither an object nor a text')
        # SAFETY: the isinstance above proves a dict; the keys of a JSON object are text.
        body = cast('Mapping[str, object]', raw_body)
        if 'TASK' in body:
            task = body['TASK']
            if not isinstance(task, dict):
                raise PerennialDefect(subject, f'core fact broken: a blueprint TASK body is {type(task).__name__}, not an object')
            # SAFETY: the isinstance above proves a dict; the keys of a JSON object are text.
            name = required_field(cast('Mapping[str, object]', task), 'task_name', subject)
            if not isinstance(name, str):
                raise PerennialDefect(subject, f'core fact broken: a blueprint TASK task_name is {name!r}, not text')
            found_targets.append(('TASK', name))
        elif 'CHILD_WORKFLOW' in body:
            child = body['CHILD_WORKFLOW']
            if not isinstance(child, dict):
                raise PerennialDefect(subject, f'core fact broken: a blueprint CHILD_WORKFLOW body is {type(child).__name__}, not an object')
            # SAFETY: the isinstance above proves a dict; the keys of a JSON object are text.
            child_name = required_field(cast('Mapping[str, object]', child), 'workflow_name', subject)
            if not isinstance(child_name, str):
                raise PerennialDefect(subject, f'core fact broken: a blueprint CHILD_WORKFLOW workflow_name is {child_name!r}, not text')
            found_targets.append(('WORKFLOW', child_name))
    return found_targets


def _calls_of(scan: DurableBodyScan, field: Literal['step_calls', 'observed_calls', 'sent_calls']) -> list[tuple[str, str]]:
    return [(item['kind'], item['name']) for item in scan[field]]


def _add_scanned_graph_targets(
    step_definitions: list[dict[str, str]],
    named: list[tuple[str, str]],
    in_checked_graphs: list[tuple[str, str]],
) -> None:
    """Adds the targets that the scan of a builder names to the step definitions of its version, on whatever branch their
    node is. A target that the definitions do not list is added too, so the core refuses it
    (`DEFINITION_REFERENCED_NOT_LISTED`). A target of a checked graph is not added here: `_merge_listed_targets` added a
    listed one, and the core refuses an unlisted one at its node (`NODE_DEFINITION_NOT_IN_DEFINITIONS`)."""
    known = {(item['kind'], item['name']) for item in step_definitions} | set(in_checked_graphs)
    step_definitions.extend({'kind': kind, 'name': name} for kind, name in dict.fromkeys(named) if (kind, name) not in known)


def _enrich_workflow_version_targets(app_defs: BridgeDict, definitions: Definitions, found: ClientCheckFindings) -> None:
    """Adds what the host checks found to the wait targets of each version: the targets of the checked graphs, and the
    targets that the scans of the bodies and of the graph builders name."""
    listed_tasks = {t.name for t in definitions._tasks}
    listed_workflows = {wf.name for wf in definitions._workflows}
    by_key = {_version_key(v): v for v in _version_entries(app_defs)}
    in_checked_graphs: dict[tuple[str, int], list[tuple[str, str]]] = {}

    for bp in found.blueprints:
        key = (bp['workflow_name'], bp['version'])
        ver = by_key.get(key)
        if ver is None:
            continue
        targets = _blueprint_targets(bp['blueprint_json'], key)
        in_checked_graphs.setdefault(key, []).extend(targets)
        _merge_listed_targets(_wait_targets_of(ver, 'step_definitions'), targets, listed_tasks, listed_workflows)

    for key, named in found.builder_targets.items():
        if key in by_key:
            _add_scanned_graph_targets(
                _wait_targets_of(by_key[key], 'step_definitions'),
                [(target.kind, target.name) for target in named],
                in_checked_graphs.get(key, []),
            )

    for scan in found.body_scans:
        key = (scan['workflow_name'], scan['version'])
        ver = by_key.get(key)
        if ver is None:
            continue
        step_cands = _calls_of(scan, 'step_calls')
        step_cands.extend(('TASK', inline_name) for inline_name in scan['inline_step_tasks'])
        _merge_listed_targets(_wait_targets_of(ver, 'step_definitions'), step_cands, listed_tasks, listed_workflows)
        if 'observed_definitions' in ver:
            _merge_listed_targets(
                _wait_targets_of(ver, 'observed_definitions'),
                _calls_of(scan, 'observed_calls'),
                listed_tasks,
                listed_workflows,
            )
        if 'sent_definitions' in ver:
            _merge_listed_targets(
                _wait_targets_of(ver, 'sent_definitions'),
                _calls_of(scan, 'sent_calls'),
                listed_tasks,
                listed_workflows,
            )


def compile_check_inputs(definitions: Definitions) -> BridgeDict:
    app_defs = compile_app_definitions(definitions)
    found = run_client_checks(definitions)
    _enrich_workflow_version_targets(app_defs, definitions, found)
    code = compile_app_code(definitions, body_scans=found.body_scans)
    return {
        'code': code,
        'definitions': app_defs,
        'host_problems': found.host_problems,
        'blueprints': found.blueprints,
        'body_scans': found.body_scans,
        'record_unions': found.record_unions,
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
    # SAFETY: the compiled client config of `ClientSettings.config`; `None` when the caller did not compile it.
    compiled_config: Mapping[str, object] | None = None,
) -> BridgeDict:
    app_defs = compile_app_definitions(definitions)
    found = run_client_checks(definitions)
    _enrich_workflow_version_targets(app_defs, definitions, found)
    code = compile_app_code(definitions, worker=worker, value_codec=value_codec, body_scans=found.body_scans)
    config = (
        compiled_config
        if compiled_config is not None
        else compile_client_config(
            database=database,
            worker=worker,
            scheduler=scheduler,
            app_databases=app_databases,
            telemetry=telemetry,
            refuse_sends_and_starts=refuse_sends_and_starts,
            give_up_after=give_up_after,
        )
    )
    return {
        'config': config,
        'code': code,
        'definitions': app_defs,
        'host_problems': found.host_problems,
        'blueprints': found.blueprints,
        'body_scans': found.body_scans,
        'record_unions': found.record_unions,
    }


def compile_test_runtime_inputs(definitions: Definitions) -> BridgeDict:
    app_defs = compile_app_definitions(definitions)
    found = run_client_checks(definitions)
    _enrich_workflow_version_targets(app_defs, definitions, found)
    code = compile_app_code(definitions, body_scans=found.body_scans)
    return {
        'code': code,
        'definitions': app_defs,
        'host_problems': found.host_problems,
        'blueprints': found.blueprints,
        'body_scans': found.body_scans,
        'record_unions': found.record_unions,
    }


# SAFETY: raw is the location value of a core answer (a `BridgeDict` value, so `object`): either a mapping with file/line/column or a mapping with cause, checked by its keys below.
def _public_problem_location(raw: object) -> ProblemLocation:
    from perennial._app import NoSourceCause, NoSourceLocation, SourceLocation

    if isinstance(raw, Mapping):
        if 'file' in raw:
            return SourceLocation(
                # SAFETY: the core answer gives a source location with a string file, an int line and an int column.
                file=cast('str', raw['file']),
                # SAFETY: the core answer gives a source location with a string file, an int line and an int column.
                line=cast('int', raw['line']),
                # SAFETY: the core answer gives a source location with a string file, an int line and an int column.
                column=cast('int', raw['column']),
            )
        if 'cause' in raw:
            # SAFETY: the core answer gives a no-source cause text of the public cause set.
            return NoSourceLocation(cause=NoSourceCause(cast('str', raw['cause'])))
    return NoSourceLocation(cause=NoSourceCause.NOT_CAPTURED)


# SAFETY: `raw_problems` is the `findings` or `problems` value of a core answer (a `BridgeDict` value, so `object`): a list of dicts with the string keys `code`, `severity`, `subject` and `detail`.
def decode_config_problems(raw_problems: object) -> tuple[ConfigProblem, ...]:
    """The problems of a core check answer, as public problems. A passed check sends its findings here. Pure."""
    from perennial._app import CheckSubject, ConfigProblem

    # SAFETY: the core answer lists dicts with the string keys `code`, `severity`, `subject` and `detail`.
    items = cast('list[dict[str, object]]', raw_problems)
    return tuple(
        ConfigProblem(
            # SAFETY: the core answer gives a code text listed by the check catalog.
            code=check_problem_code_of(cast('str', p['code'])),
            severity='PROBLEM' if p['severity'] == 'PROBLEM' else 'FINDING',
            # SAFETY: the core answer gives the subject text of the problem.
            subject=CheckSubject(text=cast('str', p['subject'])),
            # SAFETY: the core answer gives the detail text of the problem.
            detail=cast('str', p['detail']),
            # SAFETY: the core answer gives a location dict (`file,line,column` or `cause`).
            location=_public_problem_location(p.get('location')),
        )
        for p in items
    )


# SAFETY: `raw_defaults` is the `defaults` value of a core answer (a `BridgeDict` value, so `object`): a list of dicts with the string key `subject` and the list `used` of dicts with the string keys `option` and `value`.
def decode_defaults(raw_defaults: object) -> tuple[DefinitionDefaults, ...]:
    """The defaults of a passed core check answer, as public records. Pure."""
    from perennial._app import CheckSubject, DefaultedOption, DefinitionDefaults, UsedDefault

    # SAFETY: the core answer lists dicts with the string key `subject` and the list `used` of dicts with `option` and `value`.
    items = cast('list[dict[str, Any]]', raw_defaults)
    decoded: list[DefinitionDefaults] = []
    for item in items:
        used = [UsedDefault(option=DefaultedOption(entry['option']), value=entry['value']) for entry in item['used']]
        if not used:
            raise PerennialDefect('app.check', f"core fact broken: the definition {item['subject']} is listed with no default")
        decoded.append(DefinitionDefaults(subject=CheckSubject(text=item['subject']), used=(used[0], *used[1:])))
    return tuple(decoded)


# SAFETY: `raw_problems` is the `problems` value of a core answer (a `BridgeDict` value, so `object`): a list of dicts with the string keys `code`, `severity`, `subject` and `detail`.
def decode_invalid_config(raw_problems: object, call: CallName) -> InvalidConfig:
    from perennial._app import CheckSubject, ConfigProblem, InvalidConfig, NoSourceCause, NoSourceLocation

    # SAFETY: the core answer lists dicts with the string keys `code`, `severity`, `subject` and `detail`.
    items = cast('list[dict[str, object]]', raw_problems)
    parsed: list[ConfigProblem] = [
        ConfigProblem(
            # SAFETY: the core answer gives a code text listed by the check catalog.
            code=check_problem_code_of(cast('str', p['code'])),
            severity='PROBLEM' if p['severity'] == 'PROBLEM' else 'FINDING',
            # SAFETY: the core answer gives the subject text of the problem.
            subject=CheckSubject(text=cast('str', p['subject'])),
            # SAFETY: the core answer gives the detail text of the problem.
            detail=cast('str', p['detail']),
            # SAFETY: the core answer gives a location dict (`file,line,column` or `cause`).
            location=_public_problem_location(p.get('location')),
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
                location=NoSourceLocation(cause=NoSourceCause.NOT_CAPTURED),
            )
        )
    return InvalidConfig(problems=(parsed[0], *parsed[1:]), call=call)




def give_up_after_problem(give_up_after: timedelta | None) -> ConfigProblem | None:
    """A `VALUE_OUT_OF_BOUND` problem when `give_up_after` is negative or above `GIVE_UP_AFTER_MAXIMUM_MICROSECONDS`.
    Zero is allowed: it means one try (the meaning of the core). `None` is the default of the core. Pure."""
    from perennial._app import (
        CheckSubject as PublicCheckSubject,
        ConfigProblem as PublicConfigProblem,
        NoSourceCause,
        NoSourceLocation,
    )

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
        location=NoSourceLocation(cause=NoSourceCause.NOT_CAPTURED),
    )


def client_refusal(
    definitions: Definitions,
    call: CallName,
    *,
    give_up_after: timedelta | None = None,
    settings: ClientSettings | None = None,
) -> InvalidConfig | None:
    """`InvalidConfig` for a problem that the core check cannot see, else `None`.

    It checks `give_up_after`, the definitions that the core cannot read (`definition_bounds`: a name that UTF-8 cannot
    encode, an error code that is not text), and, when `settings` is given, the settings of the app that the bridge
    reads in a fixed width (`config_bound_problems`). The core owns every bound of the definitions: it reads each
    declared number wide and refuses it at its check, and it parses the text of each schedule pattern with the rest of
    the check. Every problem is in the one refusal, after the problems that the core finds in the definitions, so the
    definitions are refused all at once. A host problem is not decided here: `create` sends it, and the core gives it
    its severity. Pure, no I/O.
    """
    from perennial._app import InvalidConfig as PublicInvalidConfig

    bounds: list[ConfigProblem] = []
    given_up = give_up_after_problem(give_up_after)
    if given_up is not None:
        bounds.append(given_up)
    definition_found = definition_bounds(definitions)
    bounds.extend(definition_found.problems)
    if settings is not None:
        bounds.extend(config_bound_problems(settings.config, settings.duplicate_app_databases))
    if not bounds:
        return None
    core_problems: tuple[ConfigProblem, ...] = ()
    if definition_found.core_can_read:
        raw = _core.check_definitions(compile_check_inputs(definitions))
        ok = required_field(raw, 'ok', 'client_refusal')
        if not isinstance(ok, bool):
            raise PerennialDefect('client_refusal', f'core fact broken: the check answer ok is {ok!r}, not a bool')
        if not ok:
            core_problems = decode_invalid_config(required_field(raw, 'problems', 'client_refusal'), call).problems
    problems = (*core_problems, *bounds)
    return PublicInvalidConfig(problems=(problems[0], *problems[1:]), call=call)


@dataclasses.dataclass(frozen=True, slots=True)
class ClientSettings:
    """The compiled settings of an app, as the bound check reads them: the config of the client, and the app database
    names that the caller listed more than once (a mapping keeps one entry per name). The cluster settings are part of
    the definitions, whose bounds the core checks."""

    # SAFETY: the compiled client config maps each section name to the settings of that section; `config_bound_problems` reads each section by its own type.
    config: Mapping[str, object]
    duplicate_app_databases: tuple[str, ...] = ()


def client_settings_of(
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
    names = [database_entry._name for database_entry in app_databases]
    duplicates = tuple(name for name in dict.fromkeys(names) if names.count(name) > 1)
    return ClientSettings(
        config=compile_client_config(
            database=database,
            worker=worker,
            scheduler=scheduler,
            app_databases=app_databases,
            telemetry=telemetry,
            refuse_sends_and_starts=refuse_sends_and_starts,
            give_up_after=give_up_after,
        ),
        duplicate_app_databases=duplicates,
    )


# SAFETY: the parameter is the `host_problems` value of the check inputs (a `BridgeDict` value, so `object`); it is the `list[HostProblem]` that `run_client_checks` built, and the cast below checks nothing more.
def host_findings(host_problems: object) -> list[ConfigProblem]:
    """The host problems that the core gives the severity `FINDING`, as public problems. The core answer of a passed
    `check` does not list findings, so `check` picks them here (see `HOST_FINDING_CODES`)."""
    from perennial._app import CheckSubject as PublicCheckSubject, ConfigProblem as PublicConfigProblem

    # SAFETY: `host_problems` is the `list[HostProblem]` that `run_client_checks` put in the check inputs.
    items = cast('list[HostProblem]', host_problems)
    return [
        PublicConfigProblem(
            code=CheckProblemCode(item['code']),
            severity='FINDING',
            subject=PublicCheckSubject(text=str(HostSubject.of_wire(item['subject']))),
            detail=item['detail'],
            location=_public_problem_location(item['site']),
        )
        for item in items
        if item['code'] in HOST_FINDING_CODES
    ]


# SAFETY: the parameter is the `host_problems` value of the check inputs (a `BridgeDict` value, so `object`); it is the `list[HostProblem]` that `run_client_checks` built.
def host_problems_that_block(host_problems: object) -> list[HostProblem]:
    """The host problems without the findings (`HOST_FINDING_CODES`)."""
    # SAFETY: `host_problems` is the `list[HostProblem]` that `run_client_checks` put in the check inputs.
    return [item for item in cast('list[HostProblem]', host_problems) if item['code'] not in HOST_FINDING_CODES]
