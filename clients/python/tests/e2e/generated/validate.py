"""Validity rules of a case (design 1.6). The generator makes cases that pass; the shrinker uses the same rules.

`validate` returns every broken rule. A generated case with a broken rule is a generator defect.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Final, Literal, get_args

from tests.e2e.generated.bounds import (
    ENGINE_RUN_DEPTH_LIMIT,
    GEN_VERSION,
    KEY_BYTES_MAXIMUM,
    LAST_WINDOW,
    MAX_ATTEMPTS,
    MAX_DURATION_UNITS,
    MAX_EVENTS,
    MAX_EVENTS_PER_WINDOW,
    MAX_FANOUT,
    MAX_FAULTS,
    MAX_GRAPH_NODES,
    MAX_RUN_DEPTH,
    MAX_RUNS,
    MAX_SIGNALS_PER_RUN,
    MAX_STATEMENTS,
    MAX_STATEMENT_TEXT_BYTES,
    MAX_WAIT_MEMBERS,
)
from tests.e2e.generated.case import (
    AllOf,
    AnyOf,
    ArrivalMember,
    BodyRaises,
    Case,
    ChildNode,
    Durable,
    Graph,
    JoinNode,
    Join,
    Mode,
    NodeQueue,
    OnFail,
    OnFailContinue,
    OnFailReturnErr,
    OnFailReturnOutcome,
    ReturnErr,
    ReturnOk,
    OutcomeOf,
    PendingMember,
    QuorumOf,
    RunChild,
    RunStep,
    Run,
    SignalWaitNode,
    SleepNode,
    StartChild,
    StartStep,
    StartStepList,
    Stmt,
    StopSteps,
    Sleep,
    SendKey,
    CancelRun,
    KeyedStart,
    MoveToVersion,
    NewSegment,
    PauseRun,
    ResumeRun,
    Publish,
    Read,
    Record,
    RepeatStart,
    Send,
    SendSignal,
    StartRun,
    TaskNode,
    ValueOf,
    WaitAll,
    WaitAllList,
    WaitFirst,
    Work,
    ScriptDeclaredError,
    seed_value,
    CaseTextError,
)
from tests.e2e.generated.palette_spec import (
    CRASH_POINTS,
    DATABASE_TASKS,
    DURABLE_SIGNALS,
    ERROR_CODES,
    FANOUT_TASK,
    GRAPH_SIGNALS,
    LIMIT_OF_TASK,
    LIMITED_TASKS,
    QUEUED_TASKS,
    RETRY_SPECS,
    SEND_TASKS,
)

Rule = Literal[
    'header',
    'path',
    'bound',
    'label',
    'wait',
    'step_kind',
    'script',
    'graph_shape',
    'join',
    'binding',
    'graph_end',
    'signal',
    'quarantine',
    'key',
    'limit',
    'event',
    'fault',
    'time',
]


@dataclass(frozen=True, slots=True)
class Violation:
    """One broken rule: the rule family, the subject (a path, label or node) and the cause."""

    rule: Rule
    subject: str
    cause: str


ALL_MODES: Final[tuple[str, ...]] = get_args(Mode)


def iter_runs(run: Run) -> Iterator[tuple[Run, int]]:
    """Every workflow run of the tree below `run`, with its depth (the root has depth 1)."""
    stack: list[tuple[Run, int]] = [(run, 1)]
    while stack:
        current, depth = stack.pop()
        yield current, depth
        for child in child_runs(current):
            stack.append((child, depth + 1))


def child_runs(run: Run) -> tuple[Run, ...]:
    """The runs below `run`: its children and the runs that its body starts. A `StartRun` that repeats an earlier keyed start
    names the same run, so it is listed once."""
    match run:
        case Durable():
            found: list[Run] = []
            for body in durable_bodies(run):
                for s in body:
                    match s:
                        case RunChild(child=child) | StartChild(child=child):
                            found.append(child)
                        case StartRun(child=child) if child not in found:
                            found.append(child)
                        case _:
                            pass
            return tuple(found)
        case Graph(nodes=nodes):
            return tuple(n.child for n in nodes if isinstance(n, ChildNode))


def durable_bodies(run: Durable) -> tuple[tuple[Stmt, ...], ...]:
    """The statement bodies of a durable run: its first segment and the next segment of a `NewSegment` ending."""
    bodies: list[tuple[Stmt, ...]] = [run.body]
    ending = run.ending
    while isinstance(ending, NewSegment):
        bodies.append(ending.body)
        ending = ending.ending
    return tuple(bodies)


def works_of(run: Run) -> tuple[Work, ...]:
    """The works that `run` itself makes (not those of its children). A `Send` that repeats an earlier keyed send makes no
    new work: its work is the earlier one (`sent_works` lists each work once)."""
    found: list[Work] = []
    match run:
        case Durable():
            for body in durable_bodies(run):
                for stmt in body:
                    match stmt:
                        case RunStep(work=work) | StartStep(work=work):
                            found.append(work)
                        case StartStepList(works=works):
                            found.extend(works)
                        case Send(work=work) if work not in found:
                            found.append(work)
                        case _:
                            pass
        case Graph(nodes=nodes):
            found.extend(n.work for n in nodes if isinstance(n, TaskNode))
    return tuple(found)


def join_refs(join: Join) -> tuple[str, ...]:
    return tuple(r.node for r in join.refs)


def declared_signals(run: Run) -> tuple[str, ...]:
    match run:
        case Durable():
            return DURABLE_SIGNALS
        case Graph():
            return GRAPH_SIGNALS


def consumers_of(run: Run) -> list[tuple[str, str | None]]:
    """The (signal, match_key) pairs that a run's waits consume."""
    pairs: list[tuple[str, str | None]] = []
    match run:
        case Durable():
            for body in durable_bodies(run):
                for stmt in body:
                    if isinstance(stmt, WaitFirst):
                        pairs.extend((m.signal, m.match_key) for m in stmt.members if isinstance(m, ArrivalMember))
        case Graph(nodes=nodes):
            pairs.extend((n.signal, n.match_key) for n in nodes if isinstance(n, SignalWaitNode))
    return pairs


def work_duration(work: Work) -> int:
    """Worst number of whole units from the start of a work to its end: slow retries only."""
    spec = RETRY_SPECS[work.palette_task]
    return (spec.max_attempts - 1) * spec.delay_units


def worst_length(run: Run) -> int:
    """Upper bound of the units from the start of `run` to its end. Every wait has a bound, so this always holds."""
    match run:
        case Durable():
            total = 0
            for body in durable_bodies(run):
                total += _durable_worst(body)
            return total
        case Graph(nodes=nodes):
            return _graph_worst(nodes)


def _durable_worst(body: tuple[object, ...]) -> int:
    """Worst end of a durable body. A child kept running at the parent's end counts: it must end inside the windows."""
    now = 0
    handle_end: dict[str, int] = {}
    kept_end = 0
    line_end: dict[str, int] = {}
    for stmt in body:
        match stmt:
            case StartRun(child=child):
                kept_end = max(kept_end, now + worst_length(child))
            case Send(work=work):
                # a run that waits for a place starts when the run before it in the line ends (a retry keeps the place)
                start = now
                if LIMIT_OF_TASK.get(work.palette_task) == 'WAIT':
                    start = max(now, line_end.get(work.palette_task, now))
                    line_end[work.palette_task] = start + work_duration(work)
                kept_end = max(kept_end, start + work_duration(work))
            case RunStep(work=work):
                now += work_duration(work)
            case StartStep(label=label, work=work):
                handle_end[label] = now + work_duration(work)
            case StartStepList(label=label, works=works):
                handle_end[label] = now + max((work_duration(w) for w in works), default=0)
            case RunChild(child=child):
                now += worst_length(child)
            case StartChild(label=label, child=child, at_parent_end=at_parent_end):
                handle_end[label] = now + worst_length(child)
                if at_parent_end == 'KEEP_RUNNING':
                    kept_end = max(kept_end, handle_end[label])
            case WaitFirst(until=until):
                now += until
            case WaitAll(labels=labels):
                now = max([now, *(handle_end.get(label, now) for label in labels)])
            case WaitAllList(label=label):
                now = max(now, handle_end.get(label, now))
            case Sleep(units=units):
                now += units
            case _:
                pass
    return max(now, kept_end)


def _graph_worst(nodes: tuple[object, ...]) -> int:
    end_of: dict[str, int] = {}
    longest = 0
    for node in nodes:
        match node:
            case TaskNode(id=node_id, work=work, waits_for=waits_for):
                finish = _ready(waits_for, end_of) + work_duration(work)
            case ChildNode(id=node_id, child=child, waits_for=waits_for):
                finish = _ready(waits_for, end_of) + worst_length(child)
            case SignalWaitNode(id=node_id, until=until, waits_for=waits_for):
                finish = _ready(waits_for, end_of) + until
            case SleepNode(id=node_id, units=units, waits_for=waits_for):
                finish = _ready(waits_for, end_of) + units
            case JoinNode(id=node_id, join=join):
                finish = _ready(join, end_of)
            case _:
                continue
        end_of[node_id] = finish
        longest = max(longest, finish)
    return longest


def _ready(join: Join | None, end_of: dict[str, int]) -> int:
    if join is None:
        return 0
    return max((end_of.get(ref.node, 0) for ref in join.refs), default=0)


def validate(case: Case) -> tuple[Violation, ...]:
    """Every broken rule of `case`. An empty result means the case is valid."""
    found: list[Violation] = []
    _check_header(case, found)
    _check_tree(case, found)
    _check_events(case, found)
    _check_quarantine(case, found)
    _check_faults(case, found)
    return tuple(found)


def _check_header(case: Case, found: list[Violation]) -> None:
    if case.gen_version != GEN_VERSION:
        found.append(Violation('header', 'gen_version', f'{case.gen_version} is not {GEN_VERSION}'))
    try:
        seed_value(case.seed)
    except CaseTextError as error:
        found.append(Violation('header', 'seed', str(error)))


def _check_tree(case: Case, found: list[Violation]) -> None:
    runs = list(iter_runs(case.program))
    paths = [r.path for r, _ in runs]
    work_paths = [w.path for r, _ in runs for w in works_of(r)]
    every = Counter(paths + work_paths)
    for path, count in every.items():
        if count > 1:
            found.append(Violation('path', path, f'used {count} times'))
    total_runs = len(paths) + len(work_paths) + (1 if case.root_send is not None else 0)
    if total_runs > MAX_RUNS:
        found.append(Violation('bound', 'runs', f'{total_runs} runs exceed MAX_RUNS {MAX_RUNS}'))
    deepest = max(depth for _, depth in runs)
    chain = _is_chain(case.program)
    if deepest > (ENGINE_RUN_DEPTH_LIMIT if chain else MAX_RUN_DEPTH):
        found.append(Violation('bound', 'depth', f'depth {deepest} exceeds the limit for this shape'))
    worst = worst_length(case.program)
    if case.root_send is not None:
        worst = max(worst, work_duration(case.root_send.work))
    if worst > LAST_WINDOW:
        found.append(Violation('time', case.program.path, 'worst end is after the last window'))
    _check_root_send(case, paths + work_paths, found)
    _check_send_scopes(runs, found)
    for run, _ in runs:
        match run:
            case Durable():
                _check_durable(run, case.mode, found)
            case Graph():
                _check_graph(run, case.mode, found)
        _check_consumers(run, found)
        if isinstance(run, Durable):
            _check_keys_and_limits(run, found)
        for child in child_runs(run):
            if not child.path.startswith(run.path + '.'):
                found.append(Violation('path', child.path, f'is not below {run.path}'))


def _check_root_send(case: Case, used_paths: list[str], found: list[Violation]) -> None:
    """The outside keyed send root: one queued palette task at a fresh path with a valid key."""
    root = case.root_send
    if root is None:
        return
    if root.work.path in used_paths:
        found.append(Violation('path', root.work.path, 'the root send path is used twice'))
    if root.work.palette_task not in QUEUED_TASKS:
        found.append(Violation('step_kind', root.work.path, f'{root.work.palette_task} cannot be the root send'))
    if not 1 <= len(root.work.script) <= MAX_ATTEMPTS:
        found.append(Violation('script', root.work.path, f'script length {len(root.work.script)} is outside 1..{MAX_ATTEMPTS}'))
    for behaviour in root.work.script:
        if isinstance(behaviour, ScriptDeclaredError) and behaviour.code not in ERROR_CODES:
            found.append(Violation('script', root.work.path, f'unknown error code {behaviour.code}'))
    _check_key_text(root.key, 'root_send', found)


def _check_send_scopes(runs: list[tuple[Run, int]], found: list[Violation]) -> None:
    """A key text is used by one run only, and the runs of the limited tasks are all sent by one run, so the order of arrival
    at a key or a limit is the statement order of that run."""
    key_owner: dict[str, str] = {}
    limit_senders: set[str] = set()
    for run, _ in runs:
        if not isinstance(run, Durable):
            continue
        for stmt in run.body:
            key = stmt.key if isinstance(stmt, (Send, StartRun)) else None
            if key is not None and key_owner.setdefault(key.text, run.path) != run.path:
                found.append(Violation('key', key.text, f'used by {key_owner[key.text]} and by {run.path}'))
            if isinstance(stmt, Send) and stmt.work.palette_task in LIMITED_TASKS:
                limit_senders.add(run.path)
    if len(limit_senders) > 1:
        found.append(Violation('limit', 'limited tasks', f'sent by {sorted(limit_senders)}: one run sends them all'))


def _is_chain(run: Run) -> bool:
    """A depth-limit chain: every run is a durable run with one `RunChild` body or no body."""
    current: Run = run
    while True:
        match current:
            case Durable(body=(RunChild(child=child),)):
                current = child
            case Durable(body=()):
                return True
            case _:
                return False


def _check_work(work: Work, kind: str, mode: Mode, in_list: bool, found: list[Violation]) -> None:
    allowed = DATABASE_TASKS if kind == 'database' else QUEUED_TASKS
    if in_list:
        allowed = (FANOUT_TASK, *QUEUED_TASKS)
    if work.palette_task not in allowed:
        found.append(Violation('step_kind', work.path, f'{work.palette_task} does not fit step kind {kind}'))
    if kind == 'inline' and mode != 'shared_async':
        found.append(Violation('step_kind', work.path, 'an inline step needs the mode shared_async'))
    if not 1 <= len(work.script) <= MAX_ATTEMPTS:
        found.append(Violation('script', work.path, f'script length {len(work.script)} is outside 1..{MAX_ATTEMPTS}'))
    for behaviour in work.script:
        if isinstance(behaviour, ScriptDeclaredError) and behaviour.code not in ERROR_CODES:
            found.append(Violation('script', work.path, f'unknown error code {behaviour.code}'))


def _check_code(code: str, subject: str, found: list[Violation]) -> None:
    if code not in ERROR_CODES:
        found.append(Violation('script', subject, f'unknown error code {code}'))


def _check_durable(run: Durable, mode: Mode, found: list[Violation]) -> None:
    if run.version not in (1, 2):
        found.append(Violation('header', run.path, f'version {run.version} is not 1 or 2'))
    bodies = durable_bodies(run)
    for index_body, body in enumerate(bodies):
        if not 0 <= len(body) <= MAX_STATEMENTS:
            found.append(Violation('bound', run.path, f'{len(body)} statements exceed MAX_STATEMENTS {MAX_STATEMENTS}'))
        kinds: dict[str, str] = {}
        used: set[str] = set()
        current_ending = run.ending
        for _ in range(index_body):
            current_ending = current_ending.ending if isinstance(current_ending, NewSegment) else current_ending
        for index, stmt in enumerate(body):
            where = f'{run.path}.stmt{index}'
            match stmt:
                case RunStep(kind=kind, work=work, on_fail=on_fail):
                    _check_work(work, kind, mode, False, found)
                    _check_on_fail(on_fail, where, found)
                case RunChild(on_fail=on_fail):
                    _check_on_fail(on_fail, where, found)
                case StartStep(label=label, work=work):
                    _check_work(work, 'queued', mode, False, found)
                    _new_label(label, 'step', kinds, where, found)
                case StartStepList(label=label, works=works, limit=limit):
                    _new_label(label, 'list', kinds, where, found)
                    if not 1 <= len(works) <= MAX_FANOUT:
                        found.append(Violation('bound', where, f'{len(works)} list members outside 1..{MAX_FANOUT}'))
                    for work in works:
                        _check_work(work, 'queued', mode, True, found)
                        if limit == 'per_creating_run' and work.palette_task != FANOUT_TASK:
                            found.append(Violation('step_kind', work.path, 'a limited list uses gen_task_fanout'))
                        if limit == 'none' and work.palette_task == FANOUT_TASK:
                            found.append(Violation('step_kind', work.path, 'gen_task_fanout needs the per-run limit'))
                case StartChild(label=label):
                    _new_label(label, 'child', kinds, where, found)
                case WaitFirst(members=members, until=until):
                    _check_wait_first(members, until, kinds, used, where, found)
                case WaitAll(labels=labels):
                    _use_labels(labels, ('step', 'child'), kinds, used, where, found)
                    if not 1 <= len(labels) <= MAX_WAIT_MEMBERS:
                        found.append(Violation('wait', where, f'{len(labels)} labels outside 1..{MAX_WAIT_MEMBERS}'))
                case WaitAllList(label=label):
                    _use_labels((label,), ('list',), kinds, used, where, found)
                case StopSteps(labels=labels):
                    _use_labels(labels, ('step',), kinds, used, where, found)
                    if not 1 <= len(labels) <= MAX_WAIT_MEMBERS:
                        found.append(Violation('wait', where, f'{len(labels)} labels outside 1..{MAX_WAIT_MEMBERS}'))
                case Sleep(units=units):
                    _check_units(units, where, found)
                case Publish(text=text) | Record(text=text):
                    _check_statement_text(text, where, found)
                case Read():
                    pass
                case Send(work=work, key=key):
                    _check_send(work, key, where, found)
                case StartRun(key=key):
                    _check_key_text(key, where, found)
        if isinstance(current_ending, NewSegment):
            if not 0 <= len(body) <= MAX_STATEMENTS:
                pass
            leftover = sorted(set(kinds) - used)
            if leftover:
                found.append(Violation('wait', run.path, f'new segment with open handles {leftover}'))
        match current_ending:
            case ReturnErr(code=code):
                _check_code(code, run.path, found)
            case NewSegment(version=version, ending=next_ending):
                if version not in (1, 2):
                    found.append(Violation('header', run.path, f'new segment version {version} is not 1 or 2'))
                match next_ending:
                    case ReturnErr(code=code):
                        _check_code(code, run.path, found)
                    case ReturnOk() | BodyRaises():
                        pass
            case ReturnOk() | BodyRaises():
                pass


def _check_send(work: Work, key: SendKey | None, where: str, found: list[Violation]) -> None:
    if work.palette_task not in SEND_TASKS:
        found.append(Violation('step_kind', work.path, f'{work.palette_task} cannot be sent'))
    if not 1 <= len(work.script) <= MAX_ATTEMPTS:
        found.append(Violation('script', work.path, f'script length {len(work.script)} is outside 1..{MAX_ATTEMPTS}'))
    for behaviour in work.script:
        if isinstance(behaviour, ScriptDeclaredError) and behaviour.code not in ERROR_CODES:
            found.append(Violation('script', work.path, f'unknown error code {behaviour.code}'))
    _check_key_text(key, where, found)


def _check_key_text(key: SendKey | None, where: str, found: list[Violation]) -> None:
    if key is not None and not 1 <= len(key.text.encode('ascii', errors='replace')) <= KEY_BYTES_MAXIMUM:
        found.append(Violation('key', where, f'key {key.text!r} has no 1 to {KEY_BYTES_MAXIMUM} ASCII bytes'))
    if key is not None and not key.text.isascii():
        found.append(Violation('key', where, f'key {key.text!r} is not ASCII'))


def _kind_of_keyed(subject: Work | Run) -> str:
    """What a key names: the palette task of a sent work, or the form of a started run. A key shared by two kinds is not
    generated: the scope of a key is not modelled."""
    match subject:
        case Work(palette_task=task):
            return task
        case Durable():
            return 'durable'
        case Graph():
            return 'graph'


def _check_keys_and_limits(run: Durable, found: list[Violation]) -> None:
    """A key names one work or one started run: the same key with an equal subject repeats the call, with another subject of the
    same kind it conflicts. The order of two calls is the statement order, so a key is used in the body of one run only
    (checked by `_check_send_scopes`)."""
    first: dict[str, Work | Run] = {}
    keys: dict[str, SendKey] = {}
    repeated: dict[Work | Run, SendKey | None] = {}
    for index, stmt in enumerate(run.body):
        match stmt:
            case Send(work=subject, key=key):
                pass
            case StartRun(child=subject, key=key):
                pass
            case _:
                continue
        where = f'{run.path}.stmt{index}'
        if subject in repeated and (key is None or repeated[subject] != key):
            found.append(Violation('key', where, f'{subject.path} is made again without its key'))
        repeated.setdefault(subject, key)
        if key is None:
            continue
        if keys.setdefault(key.text, key) != key:
            found.append(Violation('key', where, f'key {key.text} is used with two keep words'))
        earlier = first.setdefault(key.text, subject)
        if earlier != subject and _kind_of_keyed(earlier) != _kind_of_keyed(subject):
            found.append(Violation('key', where, f'key {key.text} is used for two kinds: {_kind_of_keyed(earlier)}, {_kind_of_keyed(subject)}'))
        if earlier != subject and earlier.path == subject.path:
            found.append(Violation('key', where, f'key {key.text} repeats a path with another subject'))


def _check_on_fail(on_fail: OnFail, where: str, found: list[Violation]) -> None:
    match on_fail:
        case OnFailReturnErr(code=code):
            _check_code(code, where, found)
        case OnFailContinue() | OnFailReturnOutcome():
            pass


def _check_statement_text(text: str, where: str, found: list[Violation]) -> None:
    if not text or len(text.encode('ascii', errors='replace')) > MAX_STATEMENT_TEXT_BYTES or not text.isascii():
        found.append(Violation('bound', where, f'text {text!r} is empty, not ASCII or longer than {MAX_STATEMENT_TEXT_BYTES} bytes'))


def _check_units(units: int, where: str, found: list[Violation]) -> None:
    if not 1 <= units <= MAX_DURATION_UNITS:
        found.append(Violation('bound', where, f'{units} units outside 1..{MAX_DURATION_UNITS}'))


def _new_label(label: str, kind: str, kinds: dict[str, str], where: str, found: list[Violation]) -> None:
    if label in kinds:
        found.append(Violation('label', where, f'label {label} is made twice'))
    kinds[label] = kind


def _use_labels(
    labels: tuple[str, ...],
    allowed: tuple[str, ...],
    kinds: dict[str, str],
    used: set[str],
    where: str,
    found: list[Violation],
) -> None:
    for label in labels:
        if label not in kinds:
            found.append(Violation('label', where, f'label {label} is not made before'))
        elif kinds[label] not in allowed:
            found.append(Violation('label', where, f'label {label} is a {kinds[label]}, expected {allowed}'))
        if label in used:
            found.append(Violation('label', where, f'label {label} is waited or stopped twice'))
        used.add(label)


def _check_wait_first(
    members: tuple[object, ...],
    until: int,
    kinds: dict[str, str],
    used: set[str],
    where: str,
    found: list[Violation],
) -> None:
    _check_units(until, where, found)
    if not 1 <= len(members) <= MAX_WAIT_MEMBERS:
        found.append(Violation('wait', where, f'{len(members)} members outside 1..{MAX_WAIT_MEMBERS}'))
    for member in members:
        match member:
            case PendingMember(label=label):
                _use_labels((label,), ('step', 'child'), kinds, used, where, found)
            case ArrivalMember(label=label, match_key=key):
                _new_label(label, 'arrival', kinds, where, found)
                _check_key(key, where, found)
            case _:
                found.append(Violation('wait', where, 'unknown member'))


def _check_key(key: str | None, where: str, found: list[Violation]) -> None:
    if key is not None and not 1 <= len(key.encode('utf-8')) <= KEY_BYTES_MAXIMUM:
        found.append(Violation('signal', where, f'key of {len(key.encode("utf-8"))} bytes outside 1..{KEY_BYTES_MAXIMUM}'))


def _check_consumers(run: Run, found: list[Violation]) -> None:
    pairs = consumers_of(run)
    for pair, count in Counter(pairs).items():
        if count > 1:
            found.append(Violation('signal', run.path, f'consumer {pair} appears {count} times (one per run)'))
    for signal, _ in pairs:
        if signal not in declared_signals(run):
            found.append(Violation('signal', run.path, f'{signal} is not declared for this form'))


def _check_graph(run: Graph, mode: Mode, found: list[Violation]) -> None:
    nodes = run.nodes
    if not 1 <= len(nodes) <= MAX_GRAPH_NODES:
        found.append(Violation('bound', run.path, f'{len(nodes)} nodes outside 1..{MAX_GRAPH_NODES}'))
    ids = [n.id for n in nodes]
    for node_id, count in Counter(ids).items():
        if count > 1:
            found.append(Violation('graph_shape', node_id, 'node id used twice'))
    earlier: set[str] = set()
    has_value = {n.id for n in nodes if isinstance(n, (TaskNode, ChildNode, SignalWaitNode))}
    depended: set[str] = set()
    by_id = {n.id: n for n in nodes}
    for node in nodes:
        join = node.join if isinstance(node, JoinNode) else node.waits_for
        subject = f'{run.path}.{node.id}'
        if join is not None:
            _check_join(join, earlier, subject, found)
            depended.update(join_refs(join))
        if isinstance(node, TaskNode):
            _check_node_queue(node.queue, subject, found)
            _check_work(node.work, 'queued', mode, False, found)
            _check_bindings(node, join, has_value, subject, found)
            depended.update(b.node for b in node.bind)
        if isinstance(node, SignalWaitNode):
            _check_units(node.until, subject, found)
            _check_key(node.match_key, subject, found)
        if isinstance(node, SleepNode):
            _check_units(node.units, subject, found)
        earlier.add(node.id)
    _check_graph_end(run, by_id, has_value, depended, found)


def _check_node_queue(queue: NodeQueue, subject: str, found: list[Violation]) -> None:
    match queue:
        case 'of_the_task':
            pass
        case 'not_in_definitions':
            found.append(Violation('graph_shape', subject, 'the node names a queue that the definitions do not have'))


def _check_join(join: Join, earlier: set[str], subject: str, found: list[Violation]) -> None:
    refs = join_refs(join)
    if not refs:
        found.append(Violation('join', subject, 'a join with no member'))
    if len(set(refs)) != len(refs):
        found.append(Violation('join', subject, 'a dependency appears twice'))
    for node in refs:
        if node not in earlier:
            found.append(Violation('graph_shape', subject, f'depends on {node}, which is not an earlier node'))
    match join:
        case QuorumOf(k=k) if not 1 <= k <= len(refs):
            found.append(Violation('join', subject, f'quorum {k} outside 1..{len(refs)}'))
        case _:
            pass


def _requires(join: Join | None, node: str) -> bool:
    """True when the join cannot hold unless `node` completes."""
    match join:
        case AllOf(refs=refs):
            return any(r.node == node and not r.ended for r in refs)
        case QuorumOf(k=k, refs=refs):
            return k == len(refs) and any(r.node == node and not r.ended for r in refs)
        case AnyOf(refs=refs):
            return len(refs) == 1 and not refs[0].ended and refs[0].node == node
        case None:
            return False


def _check_bindings(
    node: TaskNode, join: Join | None, has_value: set[str], subject: str, found: list[Violation]
) -> None:
    deps: set[str] = set(join_refs(join)) if join is not None else set()
    for bound in node.bind:
        match bound:
            case ValueOf(node=target):
                if not _requires(join, target):
                    found.append(Violation('binding', subject, f'value of {target}: its join does not require it'))
                if target not in has_value:
                    found.append(Violation('binding', subject, f'value of {target}: it has no value'))
            case OutcomeOf(node=target):
                if target not in deps:
                    found.append(Violation('binding', subject, f'outcome of {target}: not a dependency'))


def _check_graph_end(
    run: Graph, by_id: Mapping[str, object], has_value: set[str], depended: set[str], found: list[Violation]  # SAFETY: the nodes of the graph by id, of the different node classes of the case
) -> None:
    end = run.end
    subject = f'{run.path}.end'
    if end.output not in by_id:
        found.append(Violation('graph_end', subject, f'output {end.output} is not a node'))
        return
    if end.output not in has_value:
        found.append(Violation('graph_end', subject, f'output {end.output} has no value'))
    _check_join(end.completes_when, set(by_id), subject, found)
    if not _requires(end.completes_when, end.output):
        found.append(Violation('graph_end', subject, 'the output node is not required by the end join'))
    members = set(join_refs(end.completes_when))
    for node_id in by_id:
        if node_id not in depended and node_id not in members:
            found.append(Violation('graph_end', subject, f'sink {node_id} is not in the end join'))


def _check_events(case: Case, found: list[Violation]) -> None:
    if len(case.events) > MAX_EVENTS:
        found.append(Violation('bound', 'events', f'{len(case.events)} events exceed MAX_EVENTS {MAX_EVENTS}'))
    runs = {r.path: r for r, _ in iter_runs(case.program)}
    per_window: Counter[int] = Counter()
    per_run: Counter[str] = Counter()
    key_scope: dict[str, tuple[str, str]] = {}
    cancel_windows = {e.window for e in case.events if isinstance(e.kind, CancelRun)}
    for index, event in enumerate(case.events):
        subject = f'event{index}'
        per_window[event.window] += 1
        if not 0 <= event.window <= LAST_WINDOW:
            found.append(Violation('event', subject, f'window {event.window} outside 0..{LAST_WINDOW}'))
        run = runs.get(event.kind.path)
        if run is None:
            found.append(Violation('event', subject, f'target {event.kind.path} is not a run'))
            continue
        match event.kind:
            case SendSignal() as sent:
                per_run[sent.path] += 1
                _check_signal_event(sent, run, subject, key_scope, found)
            case CancelRun():
                pass
            case PauseRun(path=path) | ResumeRun(path=path):
                if not isinstance(run, Durable):
                    found.append(Violation('event', subject, f'a pause or resume of {path} needs a durable run'))
            case MoveToVersion(path=path, version=version):
                if not isinstance(run, Durable):
                    found.append(Violation('event', subject, f'a version move of {path} needs a durable run'))
                if version not in (1, 2):
                    found.append(Violation('event', subject, f'version {version} is not 1 or 2'))
            case RepeatStart(path=repeated):
                if not isinstance(case.root_start, KeyedStart):
                    found.append(Violation('event', subject, 'a repeat of the root start needs a keyed root start'))
                if repeated != case.program.path:
                    found.append(Violation('event', subject, f'a repeat of the root start names {repeated}, not the root {case.program.path}'))
        if event.window in cancel_windows and sum(1 for e in case.events if e.window == event.window) > 1:
            found.append(Violation('event', subject, f'window {event.window} holds a cancel and another event: the order of an outside cancel and another event is not modelled'))
    for window, count in per_window.items():
        if count > MAX_EVENTS_PER_WINDOW:
            found.append(Violation('bound', f'window{window}', f'{count} events exceed {MAX_EVENTS_PER_WINDOW}'))
    for path, count in per_run.items():
        if count > MAX_SIGNALS_PER_RUN:
            found.append(Violation('bound', path, f'{count} signals exceed MAX_SIGNALS_PER_RUN {MAX_SIGNALS_PER_RUN}'))


def _check_signal_event(
    sent: SendSignal, run: Run, subject: str, key_scope: dict[str, tuple[str, str]], found: list[Violation]
) -> None:
    if sent.signal not in declared_signals(run):
        found.append(Violation('event', subject, f'{sent.signal} is not declared by {sent.path}'))
    _check_key(sent.match_key, subject, found)
    _check_key(sent.dedup_key, subject, found)
    if sent.dedup_key is not None:
        scope = (sent.path, sent.signal)
        if key_scope.setdefault(sent.dedup_key, scope) != scope:
            found.append(Violation('event', subject, f'dedup key {sent.dedup_key} is reused for another run or signal'))


def closing_window(program: Run) -> int:
    """The first window in which an outside cancel of a root that ends with `BodyRaises` finds it blocked: the window after
    the last window in which the body can run (`worst_length`)."""
    return worst_length(program) + 1


def _check_quarantine(case: Case, found: list[Violation]) -> None:
    """A body that raises blocks its run until an outside cancel. Only the root may raise, so no other run waits for a run that
    does not end; the root has one closing cancel after the body can have raised and no signal (the answer of a blocked run to a
    signal is not modelled)."""
    for run, _ in iter_runs(case.program):
        if isinstance(run, Durable) and isinstance(run.ending, BodyRaises) and run is not case.program:
            found.append(Violation('quarantine', run.path, 'only the root run may end with a raise'))
    program = case.program
    if not (isinstance(program, Durable) and isinstance(program.ending, BodyRaises)):
        return
    closing = [e for e in case.events if isinstance(e.kind, CancelRun) and e.kind.path == program.path]
    if len(closing) != 1:
        found.append(Violation('quarantine', program.path, f'{len(closing)} cancels of the blocked root; one closes it'))
    elif closing[0].window < closing_window(program):
        found.append(Violation('quarantine', program.path, f'the cancel in window {closing[0].window} is before window {closing_window(program)}'))
    if any(isinstance(e.kind, SendSignal) and e.kind.path == program.path for e in case.events):
        found.append(Violation('quarantine', program.path, 'a signal to a blocked root is not modelled'))


def _check_faults(case: Case, found: list[Violation]) -> None:
    if len(case.faults) > MAX_FAULTS:
        found.append(Violation('bound', 'faults', f'{len(case.faults)} faults exceed MAX_FAULTS {MAX_FAULTS}'))
    steps = [f.step_index for f in case.faults]
    if len(set(steps)) != len(steps):
        found.append(Violation('fault', 'faults', 'two faults at one step index'))
    for fault in case.faults:
        if fault.step_index < 0:
            found.append(Violation('fault', str(fault.step_index), 'negative step index'))
        if fault.point not in CRASH_POINTS:
            found.append(Violation('fault', fault.point, 'unknown crash point'))
