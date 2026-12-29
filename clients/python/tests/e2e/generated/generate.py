"""The generator: one seed makes one valid case (design 1.3 to 1.6).

Valid by construction: the generator keeps a scope (labels made and not yet used, open handles, run budget, time left) and
only picks productions that the scope allows. `validate` then checks the result; a failure is a generator defect and
crashes with the seed.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Final, Literal, get_args

from tests.e2e.generated.bounds import (
    DEPTH_CHAIN_ONE_IN,
    ENGINE_RUN_DEPTH_LIMIT,
    FAULT_STEP_FACTOR,
    GEN_VERSION,
    LAST_WINDOW,
    MAX_EVENTS,
    MAX_EVENTS_PER_WINDOW,
    MAX_FANOUT,
    MAX_FAULTS,
    MAX_GRAPH_NODES,
    MAX_RUN_DEPTH,
    MAX_SIGNALS_PER_RUN,
    MAX_STATEMENTS,
    MAX_WAIT_MEMBERS,
    MAX_DURATION_UNITS,
    MAX_RUNS,
)
from tests.e2e.generated.case import (
    AllOf,
    AnyOf,
    ArrivalMember,
    AtParentEnd,
    Behaviour,
    BodyRaises,
    Bound,
    Case,
    ChildNode,
    Durable,
    Ending,
    Event,
    Fault,
    KeyedSendRoot,
    KeyedStart,
    MoveToVersion,
    NewSegment,
    PlainStart,
    RepeatStart,
    RootStart,
    Graph,
    GraphEnd,
    Join,
    JoinNode,
    ListLimit,
    Member,
    Mode,
    Node,
    OnFail,
    OnFailContinue,
    OnFailReturnErr,
    OnFailReturnOutcome,
    OutcomeOf,
    PendingMember,
    QuorumOf,
    Ref,
    ReturnErr,
    ReturnOk,
    Run,
    RunChild,
    RunStep,
    ScriptDeclaredError,
    ScriptOk,
    ScriptRaises,
    SendSignal,
    SignalWaitNode,
    SignalNameText,
    CancelRun,
    Publish,
    Read,
    ReadKindName,
    Record,
    Send,
    SendKey,
    StartRun,
    RunningStepsName,
    Sleep,
    SleepNode,
    StartChild,
    StartStep,
    StartStepList,
    Stmt,
    StopSteps,
    TaskNode,
    ValueOf,
    WaitAll,
    WaitAllList,
    WaitFirst,
    Work,
    PaletteTaskName,
    StepKindName,
    seed_text,
    seed_value,
)
from tests.e2e.generated.palette_spec import (
    CRASH_POINTS,
    DATABASE_TASKS,
    DURABLE_SIGNALS,
    ERROR_CODES,
    FANOUT_TASK,
    GRAPH_SIGNALS,
    LIMITED_TASKS,
    QUEUED_TASKS,
    RETRY_SPECS,
)
from tests.e2e.generated.rng import Rng
from tests.e2e.generated.validate import (
    Violation,
    consumers_of,
    declared_signals,
    iter_runs,
    closing_window,
    validate,
    worst_length,
    works_of,
)

# Swarm groups (design 1.5 step 2): the seed turns each group on or off, so a case holds many uses of few features.
SWARM_GROUPS: Final[tuple[str, ...]] = (
    'signals',
    'faults',
    'graphs',
    'children',
    'waits',
    'timers',
    'retries',
    'lists',
    'steps_other',
    'context',
    'commands',
    'sends',
    'keys',
    'limits',
    'quarantine',
    'hooks',
    'segments',
    'versions',
)

# Every decision site and its weights. Generator tuning: a weight changes the share of a shape, never a verdict.
WEIGHTS: Final[Mapping[str, Mapping[str, int]]] = {
    'swarm_group': {'on': 1, 'off': 1},
    'mode': {'isolated': 3, 'shared_async': 3, 'shared_thread': 2, 'mixed': 2},
    'root_form': {'durable': 3, 'graph': 2},
    'child_form': {'durable': 3, 'graph': 2},
    'run_budget': {'small': 5, 'medium': 3, 'large': 1},
    'time_budget': {'tight': 3, 'medium': 3, 'wide': 2},
    'stmt_kind': {
        'run_step': 5,
        'start_step': 3,
        'start_step_list': 2,
        'run_child': 3,
        'start_child': 3,
        'wait_first': 3,
        'wait_all': 3,
        'wait_all_list': 2,
        'stop_steps': 2,
        'sleep': 3,
        'publish': 2,
        'read': 2,
        'record': 1,
        'send': 4,
        'start_run': 3,
    },
    'send_task': {
        'gen_task_none': 3,
        'gen_task_declared': 2,
        'gen_task_loss': 2,
        'gen_task_exponential': 1,
        'gen_task_slow': 1,
        'gen_task_refuse': 4,
        'gen_task_wait': 4,
    },
    'send_key': {'none': 2, 'fresh': 3, 'replay': 2, 'conflict': 1},
    'key_keep': {'forever': 1, 'long': 1},
    'read_kind': {'now': 2, 'new_id': 2, 'origin': 1, 'root_origin': 1, 'segment_steps_left': 2, 'patch_applies': 1},
    'step_kind': {'queued': 6, 'inline': 2, 'database': 2},
    'queued_task': {
        'gen_task_none': 3,
        'gen_task_declared': 3,
        'gen_task_loss': 3,
        'gen_task_exponential': 2,
        'gen_task_slow': 1,
    },
    'database_task': {'gen_db_step': 3, 'gen_db_step_retry': 2},
    'behaviour': {'ok': 6, 'declared_error': 3, 'raises': 1},
    'on_fail': {'continue': 6, 'return_err': 2, 'return_outcome': 2},
    'ending': {'ok': 5, 'err': 1, 'raises': 1},
    'at_parent_end': {'CANCEL': 1, 'KEEP_RUNNING': 1},
    'list_limit': {'per_creating_run': 1, 'none': 1},
    'wait_member': {'pending': 3, 'arrival': 2},
    'match_key': {'none': 1, 'key': 2},
    'node_kind': {'task': 6, 'child': 2, 'signal_wait': 2, 'sleep': 2, 'join': 1},
    'node_root': {'root': 1, 'dependent': 4},
    'join_kind': {'all': 4, 'any': 2, 'quorum': 2},
    'ref_ended': {'plain': 3, 'ended': 1},
    'bind_kind': {'none': 4, 'value': 2, 'outcome': 2},
    'end_ref': {'plain': 3, 'ended': 1},
    'event_target': {'consumer': 3, 'any': 1},
    'event_key': {'matching': 3, 'other': 1},
    'dedup': {'fresh': 4, 'none': 2, 'duplicate': 1, 'conflict': 1},
    'cancel_count': {'one': 3, 'two': 1},
    'root_start': {'plain': 6, 'keyed': 2, 'keyed_lost': 2},
    'hook': {'off': 4, 'on': 1},
    'repeat_input': {'same': 1, 'other': 1},
    'cancel_target': {'root': 2, 'any': 3},
    'running_steps': {'LET_RUNNING_STEPS_FINISH': 1, 'STOP_RUNNING_STEPS': 1},
}

RUN_BUDGETS: Final[Mapping[str, tuple[int, int]]] = {'small': (1, 6), 'medium': (6, 16), 'large': (16, MAX_RUNS)}
TIME_BUDGETS: Final[Mapping[str, tuple[int, int]]] = {'tight': (0, 3), 'medium': (4, 7), 'wide': (8, LAST_WINDOW)}


class GeneratorDefect(Exception):
    """The generator made an invalid case. Subject and cause are in the message."""

    def __init__(self, seed: str, violations: tuple[Violation, ...]) -> None:
        lines = '; '.join(f'{v.rule} {v.subject}: {v.cause}' for v in violations)
        super().__init__(f'generator defect for seed {seed}: {lines}')
        self.seed = seed
        self.violations = violations


@dataclass
class _Scope:
    """What a durable body has made so far."""

    open_steps: list[str] = field(default_factory=lambda: [])
    open_lists: list[str] = field(default_factory=lambda: [])
    open_children: list[str] = field(default_factory=lambda: [])
    arrivals: set[tuple[str, str | None]] = field(default_factory=lambda: set())
    labels_made: int = 0
    path: str = 'r'
    keys_made: int = 0
    sent_with_key: dict[str, Send | StartRun] = field(default_factory=lambda: {})
    """The first `Send` or `StartRun` of each key text of this body: a replay repeats it, a conflict makes another work of its
    palette task or another run of its form."""


class _Generator:
    def __init__(self, seed: int) -> None:
        self.rng = Rng(seed)
        self.groups = {g: self.rng.pick_text('swarm_group', WEIGHTS['swarm_group']) == 'on' for g in SWARM_GROUPS}
        self.mode: Mode = self._pick_mode()
        self.runs_left = 0
        self.limit_run: str | None = None
        """The path of the one run that sends the limited tasks of this case (validate: one run sends them all)."""

    def _pick_mode(self) -> Mode:
        text = self.rng.pick_text('mode', WEIGHTS['mode'])
        match text:
            case 'isolated' | 'shared_async' | 'shared_thread' | 'mixed':
                return text
            case _:
                raise AssertionError(f'mode site gave {text}')

    # --- helpers ---------------------------------------------------------------------------------------------

    def _gated(self, site: str, blocked: set[str]) -> dict[str, int]:
        return {key: (0 if key in blocked else weight) for key, weight in WEIGHTS[site].items()}

    def _units(self, site: str, limit: int) -> int:
        return self.rng.between(site, 1, min(MAX_DURATION_UNITS, limit))

    def _code(self) -> str:
        return ERROR_CODES[self.rng.choose_index('error_code', len(ERROR_CODES))]

    def _key(self) -> str:
        return f'k{self.rng.between("key_number", 1, 2)}'

    def _hook(self) -> bool:
        if not self.groups['hooks']:
            return False
        return self.rng.pick_text('hook', WEIGHTS['hook']) == 'on'

    def _first_version(self) -> Literal[1, 2]:
        if self.groups['versions'] and self.rng.pick_text('first_version', {'v1': 1, 'v2': 1}) == 'v2':
            return 2
        return 1

    # --- works -----------------------------------------------------------------------------------------------

    def _behaviour(self) -> Behaviour:
        match self.rng.pick_text('behaviour', WEIGHTS['behaviour']):
            case 'ok':
                return ScriptOk()
            case 'declared_error':
                return ScriptDeclaredError(self._code())
            case _:
                return ScriptRaises()

    def _work(self, path: str, kind: StepKindName, fanout: bool, time_room: int) -> Work:
        task = self._task(kind, fanout, time_room)
        length = self.rng.between('script_len', 1, RETRY_SPECS[task].max_attempts)
        script = tuple(self._behaviour() for _ in range(length))
        return Work(path, task, script)

    def _task(self, kind: StepKindName, fanout: bool, time_room: int) -> PaletteTaskName:
        if fanout:
            return FANOUT_TASK
        if kind == 'database':
            return self._pick_task('database_task', set(), DATABASE_TASKS)
        blocked: set[str] = set()
        if not self.groups['retries']:
            blocked.update(t for t in QUEUED_TASKS if t != 'gen_task_none')
        if time_room < RETRY_SPECS['gen_task_slow'].delay_units:
            blocked.add('gen_task_slow')
        return self._pick_task('queued_task', blocked, QUEUED_TASKS)

    def _pick_task(self, site: str, blocked: set[str], allowed: tuple[PaletteTaskName, ...]) -> PaletteTaskName:
        text = self.rng.pick_text(site, self._gated(site, blocked))
        for task in allowed:
            if task == text:
                return task
        raise AssertionError(f'site {site} gave {text}, not one of {allowed}')

    def _step_kind(self) -> StepKindName:
        blocked: set[str] = set()
        if not self.groups['steps_other']:
            blocked.update({'inline', 'database'})
        if self.mode != 'shared_async':
            blocked.add('inline')
        picked = self.rng.pick_text('step_kind', self._gated('step_kind', blocked))
        match picked:
            case 'queued':
                return 'queued'
            case 'inline':
                return 'inline'
            case 'database':
                return 'database'
            case _:
                raise AssertionError(f'step_kind site gave {picked}')

    def _on_fail(self) -> OnFail:
        picked = self.rng.pick_text('on_fail', WEIGHTS['on_fail'])
        match picked:
            case 'continue':
                return OnFailContinue()
            case 'return_err':
                return OnFailReturnErr(self._code())
            case 'return_outcome':
                return OnFailReturnOutcome()
            case _:
                raise AssertionError(f'on_fail site gave {picked}')

    # --- durable ---------------------------------------------------------------------------------------------

    def segment_root(self, path: str, time_left: int) -> Durable:
        """A durable run that rolls into a new segment: a short first body without open handles, then a new
        segment with one step in the next version."""
        first_version = self._first_version()
        next_version: Literal[1, 2] = 2 if first_version == 1 else 1
        body: list[Stmt] = []
        if time_left >= 1:
            body.append(Sleep(1))
        next_path = f'{path}.next.s0'
        self.runs_left -= 1
        next_work = Work(next_path, 'gen_task_none', (ScriptOk(),))
        next_body: tuple[Stmt, ...] = (RunStep('queued', next_work, OnFailContinue()),)
        return Durable(path, first_version, tuple(body), NewSegment(next_version, next_body, ReturnOk()))

    def durable(self, path: str, depth: int, time_left: int) -> Durable:
        """A durable run whose worst length is at most `time_left` units."""
        scope = _Scope(path=path)
        body: list[Stmt] = []
        blocked_endings: set[str] = set() if depth == 1 and self.groups['quarantine'] else {'raises'}
        ending_word = self.rng.pick_text('ending', self._gated('ending', blocked_endings))
        if ending_word == 'raises':
            time_left = min(time_left, LAST_WINDOW - 1)  # the closing cancel needs one window after the body
        count = self.rng.between('body_len', 1, MAX_STATEMENTS)
        for index in range(count):
            stmt = self._statement(path, index, depth, time_left, tuple(body), scope)
            if stmt is None:
                break
            body.append(stmt)
        ending: Ending
        match ending_word:
            case 'err':
                ending = ReturnErr(self._code())
            case 'raises':
                ending = BodyRaises()
            case _:
                ending = ReturnOk()
        version = self._first_version()
        return Durable(path, version, tuple(body), ending)

    def _statement(
        self, path: str, index: int, depth: int, time_left: int, body: tuple[Stmt, ...], scope: _Scope
    ) -> Stmt | None:
        blocked = self._blocked_statements(depth, time_left, body, scope)
        weights = self._gated('stmt_kind', blocked)
        if sum(weights.values()) == 0:
            return None
        used = Durable(path, 1, body, ReturnOk())
        room = time_left - worst_length(used)
        kind = self.rng.pick_text('stmt_kind', weights)
        where = f'{path}.s{index}'
        candidate = self._build(kind, where, depth, time_left, room, scope)
        if candidate is None:
            return None
        if worst_length(Durable(path, 1, (*body, candidate), ReturnOk())) > time_left:
            return None
        return candidate

    def _blocked_statements(self, depth: int, time_left: int, body: tuple[Stmt, ...], scope: _Scope) -> set[str]:
        blocked: set[str] = set()
        handles = scope.open_steps + scope.open_children
        room = time_left - worst_length(Durable('x', 1, body, ReturnOk()))
        if self.runs_left < 1:
            blocked.update({'run_step', 'start_step', 'run_child', 'start_child'})
        if self.runs_left < 2 or not self.groups['lists']:
            blocked.add('start_step_list')
        if not self.groups['waits']:
            blocked.update({'start_step', 'wait_first', 'wait_all', 'wait_all_list', 'stop_steps'})
        if not self.groups['children'] or depth >= MAX_RUN_DEPTH:
            blocked.update({'run_child', 'start_child'})
        if not handles and not (self.groups['signals'] and self.groups['waits']):
            blocked.add('wait_first')
        if not handles:
            blocked.add('wait_all')
        if not scope.open_lists:
            blocked.add('wait_all_list')
        if not scope.open_steps:
            blocked.add('stop_steps')
        if not self.groups['context']:
            blocked.update({'publish', 'read', 'record'})
        if not self.groups['sends'] or self.runs_left < 1:
            blocked.add('send')
        if not self.groups['sends'] or self.runs_left < 1 or not self.groups['children'] or depth >= MAX_RUN_DEPTH:
            blocked.add('start_run')
        if room < 1 or not self.groups['timers']:
            blocked.update({'sleep', 'wait_first'})
        return blocked

    def _label(self, scope: _Scope) -> str:
        scope.labels_made += 1
        return f'L{scope.labels_made}'

    def _build(self, kind: str, where: str, depth: int, time_left: int, room: int, scope: _Scope) -> Stmt | None:
        match kind:
            case 'run_step':
                step_kind = self._step_kind()
                self.runs_left -= 1
                work = self._work(where, step_kind, False, room)
                if work.palette_task != 'gen_db_step_retry' and self._hook():
                    work = dataclasses.replace(work, hook=True)
                return RunStep(step_kind, work, self._on_fail())
            case 'start_step':
                self.runs_left -= 1
                label = self._label(scope)
                scope.open_steps.append(label)
                work = self._work(where, 'queued', False, room)
                if self._hook():
                    work = dataclasses.replace(work, hook=True)
                return StartStep(label, work)
            case 'start_step_list':
                return self._list(where, room, scope)
            case 'run_child':
                return RunChild(self._child(where, depth, room), self._on_fail())
            case 'start_child':
                label = self._label(scope)
                scope.open_children.append(label)
                return StartChild(label, self._child(where, depth, room), self._at_parent_end())
            case 'wait_first':
                return self._wait_first(scope, room)
            case 'wait_all':
                return self._wait_all(scope)
            case 'wait_all_list':
                return WaitAllList(scope.open_lists.pop(self.rng.choose_index('wait_list_pick', len(scope.open_lists))))
            case 'stop_steps':
                return self._stop_steps(scope)
            case 'sleep':
                return Sleep(self._units('sleep_units', room))
            case 'publish':
                return Publish(where)
            case 'read':
                return Read(self._read_kind())
            case 'record':
                return Record(where)
            case 'send':
                return self._send(where, room, scope)
            case 'start_run':
                return self._start_run(where, depth, room, scope)
            case _:
                raise AssertionError(f'unknown statement kind {kind}')

    def _key_use(self, scope: _Scope, repeatable: list[str]) -> str:
        """`none`, `fresh`, or (when `repeatable` holds a key of the right kind) `replay` or `conflict`."""
        blocked: set[str] = set()
        if not self.groups['keys']:
            blocked.update({'fresh', 'replay', 'conflict'})
        if not repeatable:
            blocked.update({'replay', 'conflict'})
        return self.rng.pick_text('send_key', self._gated('send_key', blocked))

    def _new_key(self, scope: _Scope) -> SendKey:
        scope.keys_made += 1
        keep = 'forever' if self.rng.pick_text('key_keep', WEIGHTS['key_keep']) == 'forever' else 'long'
        return SendKey(f'{scope.path}#k{scope.keys_made}', keep)

    def _earlier_keyed(self, scope: _Scope, kind: type[Send] | type[StartRun], texts: list[str]) -> Send | StartRun:
        earlier = scope.sent_with_key[texts[self.rng.choose_index('send_key_pick', len(texts))]]
        assert isinstance(earlier, kind) and earlier.key is not None
        return earlier

    def _send(self, where: str, room: int, scope: _Scope) -> Stmt:
        """A `Send`: a fresh run (keyed or not), the repeat of an earlier keyed send, or a keyed send of another work."""
        texts = sorted(t for t, s in scope.sent_with_key.items() if isinstance(s, Send))
        use = self._key_use(scope, texts)
        if use in ('replay', 'conflict'):
            first = self._earlier_keyed(scope, Send, texts)
            assert isinstance(first, Send) and first.key is not None
            if use == 'replay':
                return first
            self.runs_left -= 1
            return Send(self._send_work(where, first.work.palette_task), first.key)
        task = self._send_task(scope, room)
        self.runs_left -= 1
        key = self._new_key(scope) if use == 'fresh' else None
        send = Send(self._send_work(where, task), key)
        if key is not None:
            scope.sent_with_key[key.text] = send
        return send

    def _start_run(self, where: str, depth: int, room: int, scope: _Scope) -> Stmt:
        """A `StartRun`: a fresh run (keyed or not), the repeat of an earlier keyed start, or a keyed start of another run of
        the same form."""
        texts = sorted(t for t, s in scope.sent_with_key.items() if isinstance(s, StartRun))
        use = self._key_use(scope, texts)
        if use in ('replay', 'conflict'):
            first = self._earlier_keyed(scope, StartRun, texts)
            assert isinstance(first, StartRun) and first.key is not None
            if use == 'replay' or (isinstance(first.child, Graph) and self.runs_left < 2):
                return first  # a conflicting graph needs its own run and one node
            self.runs_left -= 1
            other = self.graph(where, depth + 1, room) if isinstance(first.child, Graph) else self.durable(where, depth + 1, room)
            return StartRun(other, first.key)
        key = self._new_key(scope) if use == 'fresh' else None
        start = StartRun(self._child(where, depth, room), key)
        if key is not None:
            scope.sent_with_key[key.text] = start
        return start

    def _send_task(self, scope: _Scope, room: int) -> PaletteTaskName:
        blocked: set[str] = set()
        if not self.groups['retries']:
            blocked.update(t for t in QUEUED_TASKS if t != 'gen_task_none')
            blocked.add('gen_task_wait')
        if room < RETRY_SPECS['gen_task_slow'].delay_units:
            blocked.update({'gen_task_slow', 'gen_task_wait'})
        if not self.groups['limits'] or self.limit_run not in (None, scope.path):
            blocked.update(LIMITED_TASKS)
        task = self._pick_task('send_task', blocked, (*QUEUED_TASKS, *LIMITED_TASKS))
        if task in LIMITED_TASKS:
            self.limit_run = scope.path
        return task

    def _send_work(self, where: str, task: PaletteTaskName) -> Work:
        length = self.rng.between('script_len', 1, RETRY_SPECS[task].max_attempts)
        return Work(where, task, tuple(self._behaviour() for _ in range(length)))

    def _read_kind(self) -> ReadKindName:
        text = self.rng.pick_text('read_kind', WEIGHTS['read_kind'])
        for kind in get_args(ReadKindName):
            if kind == text:
                return kind
        raise AssertionError(f'site read_kind gave {text}')

    def _at_parent_end(self) -> AtParentEnd:
        return 'CANCEL' if self.rng.pick_text('at_parent_end', WEIGHTS['at_parent_end']) == 'CANCEL' else 'KEEP_RUNNING'

    def _list(self, where: str, room: int, scope: _Scope) -> Stmt:
        size = self.rng.between('list_size', 2, min(MAX_FANOUT, self.runs_left))
        self.runs_left -= size
        limit: ListLimit = 'per_creating_run' if self.rng.pick_text('list_limit', WEIGHTS['list_limit']) == 'per_creating_run' else 'none'
        works = tuple(self._work(f'{where}.m{j}', 'queued', limit == 'per_creating_run', room) for j in range(size))
        label = self._label(scope)
        scope.open_lists.append(label)
        return StartStepList(label, works, limit)

    def _child(self, where: str, depth: int, room: int) -> Run:
        return self.run(where, depth + 1, room, can_be_graph=self.groups['graphs'])

    def _wait_first(self, scope: _Scope, room: int) -> Stmt | None:
        wanted = self.rng.between('wait_members', 1, MAX_WAIT_MEMBERS)
        members: list[Member] = []
        for _ in range(wanted):
            member = self._member(scope)
            if member is not None:
                members.append(member)
        if not members:
            return None
        return WaitFirst(tuple(members), self._units('until_units', room))

    def _member(self, scope: _Scope) -> Member | None:
        handles = scope.open_steps + scope.open_children
        blocked: set[str] = set()
        if not handles:
            blocked.add('pending')
        if not self.groups['signals']:
            blocked.add('arrival')
        weights = self._gated('wait_member', blocked)
        if sum(weights.values()) == 0:
            return None
        if self.rng.pick_text('wait_member', weights) == 'pending':
            label = handles[self.rng.choose_index('member_pick', len(handles))]
            _remove(scope, label)
            return PendingMember(label)
        return self._arrival(scope)

    def _arrival(self, scope: _Scope) -> Member | None:
        signal = DURABLE_SIGNALS[self.rng.choose_index('arrival_signal', len(DURABLE_SIGNALS))]
        key = self._key() if self.rng.pick_text('match_key', WEIGHTS['match_key']) == 'key' else None
        if (signal, key) in scope.arrivals:
            return None
        scope.arrivals.add((signal, key))
        return ArrivalMember(self._label(scope), signal, key)

    def _wait_all(self, scope: _Scope) -> Stmt:
        handles = scope.open_steps + scope.open_children
        wanted = min(self.rng.between('wait_members', 1, MAX_WAIT_MEMBERS), len(handles))
        labels: list[str] = []
        for _ in range(wanted):
            label = handles[self.rng.choose_index('member_pick', len(handles))]
            handles.remove(label)
            _remove(scope, label)
            labels.append(label)
        return WaitAll(tuple(labels))

    def _stop_steps(self, scope: _Scope) -> Stmt:
        wanted = min(self.rng.between('wait_members', 1, MAX_WAIT_MEMBERS), len(scope.open_steps))
        labels = [scope.open_steps.pop(self.rng.choose_index('member_pick', len(scope.open_steps))) for _ in range(wanted)]
        return StopSteps(tuple(labels))

    # --- graph -----------------------------------------------------------------------------------------------

    def graph(self, path: str, depth: int, time_left: int) -> Graph:
        """A graph run whose worst length is at most `time_left` units."""
        nodes: list[Node] = []
        wanted = self.rng.between('node_count', 1, MAX_GRAPH_NODES)
        for index in range(wanted):
            node = self._node(path, index, depth, time_left, tuple(nodes))
            if node is None:
                break
            nodes.append(node)
        if not nodes:
            nodes.append(self._fallback_node(path, 0))
        return Graph(path, tuple(nodes), self._graph_end(tuple(nodes)))

    def _fallback_node(self, path: str, index: int) -> Node:
        """A fast task node: used when the budget allows nothing else (the run budget is not charged below one)."""
        self.runs_left -= 1
        return TaskNode(f'n{index}', Work(f'{path}.n{index}', 'gen_task_none', (ScriptOk(),)), None, ())

    def _node(self, path: str, index: int, depth: int, time_left: int, earlier: tuple[Node, ...]) -> Node | None:
        node_id = f'n{index}'
        where = f'{path}.{node_id}'
        waits_for = self._waits_for(earlier)
        blocked: set[str] = set()
        if self.runs_left < 1:
            blocked.update({'task', 'child'})
        if not self.groups['children'] or depth >= MAX_RUN_DEPTH:
            blocked.add('child')
        if not self.groups['signals']:
            blocked.add('signal_wait')
        if not self.groups['timers']:
            blocked.update({'sleep', 'signal_wait'})
        if index == 0:
            blocked.update({'signal_wait', 'sleep', 'join'})
        if not earlier:
            blocked.add('join')
        weights = self._gated('node_kind', blocked)
        if sum(weights.values()) == 0:
            return None
        kind = self.rng.pick_text('node_kind', weights)
        draft = self._node_of_kind(kind, node_id, where, depth, time_left, waits_for, earlier)
        if draft is None:
            return None
        if worst_length(Graph(path, (*earlier, draft), GraphEnd(draft.id, AllOf((Ref(draft.id, False),))))) > time_left:
            return None
        return draft

    def _node_of_kind(
        self, kind: str, node_id: str, where: str, depth: int, time_left: int, waits_for: Join | None, earlier: tuple[Node, ...]
    ) -> Node | None:
        room = max(0, time_left - _ready_estimate(waits_for, earlier))
        match kind:
            case 'task':
                self.runs_left -= 1
                work = self._work(where, 'queued', False, room)
                if self._hook():
                    work = dataclasses.replace(work, hook=True)
                return TaskNode(node_id, work, waits_for, self._bind(waits_for, earlier))
            case 'child':
                return ChildNode(node_id, self.run(where, depth + 1, room, can_be_graph=self.groups['graphs']), waits_for)
            case 'signal_wait':
                signal = GRAPH_SIGNALS[self.rng.choose_index('node_signal', len(GRAPH_SIGNALS))]
                key = self._key() if self.rng.pick_text('match_key', WEIGHTS['match_key']) == 'key' else None
                if room < 1 or (signal, key) in _graph_consumers(earlier):
                    return None
                return SignalWaitNode(node_id, signal, key, self._units('until_units', room), waits_for)
            case 'sleep':
                if room < 1:
                    return None
                return SleepNode(node_id, self._units('sleep_units', room), waits_for)
            case 'join':
                return JoinNode(node_id, waits_for) if waits_for is not None else None
            case _:
                raise AssertionError(f'unknown node kind {kind}')

    def _waits_for(self, earlier: tuple[Node, ...]) -> Join | None:
        if not earlier or self.rng.pick_text('node_root', WEIGHTS['node_root']) == 'root':
            return None
        size = self.rng.between('join_size', 1, min(3, len(earlier)))
        pool = [n.id for n in earlier]
        chosen: list[str] = []
        for _ in range(size):
            chosen.append(pool.pop(self.rng.choose_index('join_member', len(pool))))
        chosen.sort(key=lambda node_id: int(node_id[1:]))
        refs = tuple(Ref(n, self.rng.pick_text('ref_ended', WEIGHTS['ref_ended']) == 'ended') for n in chosen)
        match self.rng.pick_text('join_kind', WEIGHTS['join_kind']):
            case 'any':
                return AnyOf(refs)
            case 'quorum':
                return QuorumOf(self.rng.between('quorum_k', 1, len(refs)), refs)
            case _:
                return AllOf(refs)

    def _bind(self, join: Join | None, earlier: tuple[Node, ...]) -> tuple[Bound, ...]:
        if join is None:
            return ()
        has_value = {n.id for n in earlier if isinstance(n, (TaskNode, ChildNode, SignalWaitNode))}
        picked = self.rng.pick_text('bind_kind', WEIGHTS['bind_kind'])
        match picked:
            case 'value':
                needed = [r.node for r in join.refs if isinstance(join, AllOf) and not r.ended and r.node in has_value]
                return (ValueOf(needed[0]),) if needed else ()
            case 'outcome':
                return (OutcomeOf(join.refs[self.rng.choose_index('bind_pick', len(join.refs))].node),)
            case 'none':
                return ()
            case _:
                raise AssertionError(f'bind_kind site gave {picked}')

    def _graph_end(self, nodes: tuple[Node, ...]) -> GraphEnd:
        valued = [n.id for n in nodes if isinstance(n, (TaskNode, ChildNode, SignalWaitNode))]
        output = valued[self.rng.choose_index('graph_output', len(valued))]
        depended: set[str] = set()
        for node in nodes:
            join = node.join if isinstance(node, JoinNode) else node.waits_for
            if join is not None:
                depended.update(r.node for r in join.refs)
        sinks = [n.id for n in nodes if n.id not in depended]
        members = sorted({output, *sinks}, key=lambda node_id: int(node_id[1:]))
        refs = tuple(
            Ref(m, m != output and self.rng.pick_text('end_ref', WEIGHTS['end_ref']) == 'ended') for m in members
        )
        return GraphEnd(output, AllOf(refs))

    # --- run, case -------------------------------------------------------------------------------------------

    def run(self, path: str, depth: int, time_left: int, can_be_graph: bool) -> Run:
        """A run of either form whose worst length is at most `time_left` units."""
        blocked: set[str] = set() if can_be_graph and self.runs_left >= 2 else {'graph'}  # a graph run needs its own run and one node
        self.runs_left -= 1
        if self.rng.pick_text('child_form', self._gated('child_form', blocked)) == 'graph':
            return self.graph(path, depth, time_left)
        return self.durable(path, depth, time_left)

    def chain(self, path: str, depth: int) -> Durable:
        """The depth-limit chain: a durable run of one `RunChild` down to the engine limit."""
        if depth == ENGINE_RUN_DEPTH_LIMIT:
            return Durable(path, 1, (), ReturnOk())
        child = self.chain(f'{path}.s0', depth + 1)
        return Durable(path, 1, (RunChild(child, OnFailContinue()),), ReturnOk())

    def events(self, program: Run) -> tuple[Event, ...]:
        signals = self.signal_events(program) if self.groups['signals'] else ()
        cancels = self.cancel_events(program, signals) if self.groups['commands'] else ()
        closing: tuple[Event, ...] = ()
        if isinstance(program, Durable) and isinstance(program.ending, BodyRaises):
            # a blocked root has no end: one cancel after the body can have raised closes it, alone in its window, and no
            # other event names the root (validate: `quarantine`)
            policy = self.rng.pick_text('running_steps', WEIGHTS['running_steps'])
            steps: RunningStepsName = 'LET_RUNNING_STEPS_FINISH' if policy == 'LET_RUNNING_STEPS_FINISH' else 'STOP_RUNNING_STEPS'
            closing = (Event(closing_window(program), CancelRun(program.path, steps)),)
            signals = tuple(e for e in signals if e.kind.path != program.path)
            cancels = tuple(e for e in cancels if e.kind.path != program.path)
        cancels = (*(e for e in cancels if e.window not in {c.window for c in closing}), *closing)
        taken = {e.window for e in cancels}
        kept = tuple(e for e in signals if e.window not in taken)[: MAX_EVENTS - len(cancels)]
        taken_all = {e.window for e in (*kept, *cancels)}
        moves = self.version_events(program, taken_all)[: MAX_EVENTS - len(kept) - len(cancels)]
        return tuple(sorted((*kept, *cancels, *moves), key=lambda event: event.window))

    def version_events(self, program: Run, taken: set[int]) -> tuple[Event, ...]:
        """One outside version move of a durable run."""
        if not self.groups['versions']:
            return ()
        durable = [run for run, _ in iter_runs(program) if isinstance(run, Durable)]
        if not durable or self.rng.below('move_roll', 3) != 0:
            return ()
        target = durable[self.rng.choose_index('move_run', len(durable))]
        version: Literal[1, 2] = 2 if target.version == 1 else 1
        horizon = min(LAST_WINDOW, worst_length(program) + 1)
        window = self.rng.below('move_window', horizon + 1)
        if window in taken:
            return ()
        return (Event(window, MoveToVersion(target.path, version)),)

    def start_plan(self, program: Run, events: tuple[Event, ...]) -> tuple[RootStart, tuple[Event, ...]]:
        """How the root is started and the repeats of that start. Drawn after every other part of the case, so no earlier draw
        moves. A repeat takes a window that holds no cancel (the order of a cancel and another event is not modelled) and
        stays inside the event bounds."""
        plans: dict[str, RootStart] = {'plain': PlainStart(), 'keyed': KeyedStart(False), 'keyed_lost': KeyedStart(True)}
        start = plans[self.rng.pick_text('root_start', WEIGHTS['root_start'])]
        if isinstance(start, PlainStart):
            return start, events
        cancel_windows = {e.window for e in events if isinstance(e.kind, CancelRun)}
        per_window: dict[int, int] = {}
        for event in events:
            per_window[event.window] = per_window.get(event.window, 0) + 1
        horizon = min(LAST_WINDOW, worst_length(program) + 1)
        repeats: list[Event] = []
        for _ in range(self.rng.between('repeat_count', 0, 2)):
            window = self.rng.between('repeat_window', 0, horizon)
            same_input = self.rng.pick_text('repeat_input', WEIGHTS['repeat_input']) == 'same'
            if window in cancel_windows or len(events) + len(repeats) >= MAX_EVENTS or per_window.get(window, 0) >= MAX_EVENTS_PER_WINDOW:
                continue
            per_window[window] = per_window.get(window, 0) + 1
            repeats.append(Event(window, RepeatStart(program.path, same_input)))
        return start, tuple(sorted((*events, *repeats), key=lambda event: event.window))

    def send_plan(self, seed: int, faults: tuple[Fault, ...]) -> KeyedSendRoot | None:
        """An outside keyed send root (a second root task run) with a kept or lost reply, drawn last so no earlier draw moves."""
        if not self.groups['sends'] or self.rng.below('root_send_roll', 6) != 0:
            return None
        task = QUEUED_TASKS[self.rng.choose_index('root_send_task', len(QUEUED_TASKS))]
        length = self.rng.between('root_send_script_len', 1, RETRY_SPECS[task].max_attempts)
        script = tuple(self._behaviour() for _ in range(length))
        lose = self.rng.pick_text('root_send_reply', {'kept': 1, 'lost': 1}) == 'lost'
        work = Work('q', task, script)
        return KeyedSendRoot(work, SendKey(f'gen-send-{seed_text(seed)}', 'long'), lose)

    def cancel_events(self, program: Run, signals: tuple[Event, ...]) -> tuple[Event, ...]:
        """One or two outside cancels, each alone in its window (a signal in that window is dropped: the order of a cancel and
        another event is not modelled)."""
        runs = [run for run, _ in iter_runs(program)]
        horizon = min(LAST_WINDOW, worst_length(program) + 1)
        count = 1 if self.rng.pick_text('cancel_count', WEIGHTS['cancel_count']) == 'one' else 2
        made: dict[int, Event] = {}
        for _ in range(count):
            target = runs[0] if self.rng.pick_text('cancel_target', WEIGHTS['cancel_target']) == 'root' else runs[self.rng.choose_index('cancel_run', len(runs))]
            window = self.rng.between('cancel_window', 0, horizon)
            policy = self.rng.pick_text('running_steps', WEIGHTS['running_steps'])
            steps: RunningStepsName = 'LET_RUNNING_STEPS_FINISH' if policy == 'LET_RUNNING_STEPS_FINISH' else 'STOP_RUNNING_STEPS'
            made.setdefault(window, Event(window, CancelRun(target.path, steps)))
        return tuple(made.values())

    def signal_events(self, program: Run) -> tuple[Event, ...]:
        runs = [run for run, _ in iter_runs(program)]
        horizon = min(LAST_WINDOW, worst_length(program) + 1)
        made: list[Event] = []
        per_window: dict[int, int] = {}
        per_run: dict[str, int] = {}
        dedup_of: dict[tuple[str, str], str] = {}
        first_content: dict[str, tuple[str, str | None]] = {}
        for index in range(self.rng.between('event_count', 0, MAX_EVENTS)):
            target, signal, key = self._event_target(runs)
            window = self.rng.between('event_window', 0, horizon)
            if per_window.get(window, 0) >= MAX_EVENTS_PER_WINDOW or per_run.get(target.path, 0) >= MAX_SIGNALS_PER_RUN:
                continue
            dedup, conflict = self._dedup(index, target.path, signal, dedup_of)
            per_window[window] = per_window.get(window, 0) + 1
            per_run[target.path] = per_run.get(target.path, 0) + 1
            payload = f'p{index}'
            if dedup is not None:
                # The same key with other content is a conflict (R14: another payload answers `SignalDedupKeyConflict`);
                # a duplicate on purpose repeats the payload and the match key of the first send, a conflict on purpose
                # repeats the match key and sends another payload.
                first_payload, first_key = first_content.setdefault(dedup, (payload, key))
                key = first_key
                payload = payload if conflict else first_payload
            made.append(Event(window, SendSignal(target.path, signal, payload, key, dedup)))
        return tuple(sorted(made, key=lambda event: event.window))

    def _event_target(self, runs: list[Run]) -> tuple[Run, SignalNameText, str | None]:
        consumers = [r for r in runs if consumers_of(r)]
        blocked: set[str] = set() if consumers else {'consumer'}
        if self.rng.pick_text('event_target', self._gated('event_target', blocked)) == 'consumer':
            run = consumers[self.rng.choose_index('event_run', len(consumers))]
            pairs = consumers_of(run)
            signal_text, key = pairs[self.rng.choose_index('event_consumer', len(pairs))]
            if self.rng.pick_text('event_key', WEIGHTS['event_key']) == 'other':
                key = self._key()
            return run, _signal(signal_text), key
        run = runs[self.rng.choose_index('event_run', len(runs))]
        declared = declared_signals(run)
        return run, _signal(declared[self.rng.choose_index('event_signal', len(declared))]), None

    def _dedup(
        self, index: int, path: str, signal: SignalNameText, dedup_of: dict[tuple[str, str], str]
    ) -> tuple[str | None, bool]:
        """The dedup key of an event and whether it is a conflict on purpose (a known key with another payload)."""
        blocked: set[str] = set() if (path, signal) in dedup_of else {'duplicate', 'conflict'}
        match self.rng.pick_text('dedup', self._gated('dedup', blocked)):
            case 'fresh':
                key = f'd{index}'
                dedup_of[(path, signal)] = key
                return key, False
            case 'duplicate':
                return dedup_of[(path, signal)], False
            case 'conflict':
                return dedup_of[(path, signal)], True
            case _:
                return None, False

    def faults(self, program: Run) -> tuple[Fault, ...]:
        if not self.groups['faults']:
            return ()
        units = sum(RETRY_SPECS[w.palette_task].max_attempts for r, _ in iter_runs(program) for w in works_of(r))
        units += sum(1 for _ in iter_runs(program))
        steps = self.rng.between('fault_count', 0, MAX_FAULTS)
        indexes: list[int] = []
        for _ in range(steps):
            index = self.rng.below('fault_step', FAULT_STEP_FACTOR * units)
            if index not in indexes:
                indexes.append(index)
        return tuple(
            Fault(index, CRASH_POINTS[self.rng.choose_index('fault_point', len(CRASH_POINTS))]) for index in sorted(indexes)
        )


def _signal(text: str) -> SignalNameText:
    match text:
        case 'GenNote' | 'GenTight' | 'GenAsk':
            return text
        case _:
            raise AssertionError(f'unknown signal {text}')


def _remove(scope: _Scope, label: str) -> None:
    if label in scope.open_steps:
        scope.open_steps.remove(label)
    if label in scope.open_children:
        scope.open_children.remove(label)


def _graph_consumers(nodes: tuple[Node, ...]) -> set[tuple[str, str | None]]:
    return {(n.signal, n.match_key) for n in nodes if isinstance(n, SignalWaitNode)}


def _ready_estimate(join: Join | None, nodes: tuple[Node, ...]) -> int:
    """Worst start of a node behind `join`: the worst end of its latest member."""
    if join is None:
        return 0
    ends = {n.id: _node_end(nodes, n) for n in nodes}
    return max((ends[r.node] for r in join.refs), default=0)


def _node_end(nodes: tuple[Node, ...], target: Node) -> int:
    """Worst end of `target` inside the graph of `nodes`."""
    end_of: dict[str, int] = {}
    for node in nodes:
        join = node.join if isinstance(node, JoinNode) else node.waits_for
        start = max((end_of[r.node] for r in join.refs), default=0) if join is not None else 0
        match node:
            case TaskNode(work=work):
                spec = RETRY_SPECS[work.palette_task]
                end_of[node.id] = start + (spec.max_attempts - 1) * spec.delay_units
            case ChildNode(child=child):
                end_of[node.id] = start + worst_length(child)
            case SignalWaitNode(until=until):
                end_of[node.id] = start + until
            case SleepNode(units=units):
                end_of[node.id] = start + units
            case JoinNode():
                end_of[node.id] = start
        if node.id == target.id:
            break
    return end_of[target.id]


def generate(seed: int) -> Case:
    """The case of `seed`. Crashes with the seed when the result is not valid."""
    gen = _Generator(seed)
    rng = gen.rng
    gen.runs_left = rng.between('run_budget', *RUN_BUDGETS[rng.pick_text('run_budget', WEIGHTS['run_budget'])])
    time_left = rng.between('time_budget', *TIME_BUDGETS[rng.pick_text('time_budget', WEIGHTS['time_budget'])])
    program: Run
    if rng.one_in('depth_chain', DEPTH_CHAIN_ONE_IN):
        program = gen.chain('r', 1)
        events: tuple[Event, ...] = ()
    else:
        can_be_graph = gen.groups['graphs']
        form = rng.pick_text('root_form', {'durable': 1, 'graph': 1 if can_be_graph else 0})
        if form == 'durable' and gen.groups['segments'] and rng.below('segment_case', 6) == 0:
            gen.runs_left -= 1
            program = gen.segment_root('r', time_left)
        else:
            gen.runs_left -= 1
            program = gen.graph('r', 1, time_left) if form == 'graph' else gen.durable('r', 1, time_left)
        events = gen.events(program)
    faults = gen.faults(program)
    root_start, events = gen.start_plan(program, events)
    root_send = gen.send_plan(seed, faults)
    if root_send is not None and count_runs(Case(GEN_VERSION, seed_text(seed), 'test_runtime', gen.mode, program, events, faults, root_start, root_send)) > MAX_RUNS:
        root_send = None
    case = Case(GEN_VERSION, seed_text(seed), 'test_runtime', gen.mode, program, events, faults, root_start, root_send)
    problems = validate(case)
    if problems:
        raise GeneratorDefect(case.seed, problems)
    return case


def generate_from_text(seed: str) -> Case:
    """The case of a seed text (16 hex digits)."""
    return generate(seed_value(seed))


def count_runs(case: Case) -> int:
    """Workflow runs plus task runs of the case (the quantity MAX_RUNS bounds)."""
    return sum(1 + len(works_of(run)) for run, _ in iter_runs(case.program)) + (1 if case.root_send is not None else 0)
