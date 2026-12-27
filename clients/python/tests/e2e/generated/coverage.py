# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Which cells of the end-to-end catalog a generated case reached (design 5 step 3, design 8 package 11).

`exercised(case, observation)` reads the case text and the observation of its run and gives the sites it made. A site is one
occurrence in the program (one step, one child, one task run, one outside signal), written as a set of
`(dimension, value)` pairs. The case-wide facts (the seat mode and the faults that fired) are part of every site.

A catalog cell is reached by a case in two ways:

- a cell of a rule (`[[rules]]`: values of one or more dimensions that happen together) is reached when ONE site holds
  all its pairs. Two occurrences that each hold half of the pairs do not reach it.
- a higher-order cell (`[[xcells]]`: a whole scenario) is reached when the union of the sites of the case holds all its pairs.

The mapping states only facts that the case text and the observation show. A value that the grammar cannot make is not in
`PRODUCIBLE`; a cell that needs one is listed apart from a cell that the grammar can make and no case reached.

`CaseCoverage` is the record of one seed; `CoverageReport` adds records. `coverage_gaps` lists what no case reached.
"""

from __future__ import annotations

import tomllib
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Literal, cast

from tests.e2e.generated.bounds import ENGINE_RUN_DEPTH_LIMIT
from tests.e2e.generated.case import (
    ArrivalMember,
    Case,
    ChildNode,
    Durable,
    Graph,
    Run,
    RunChild,
    RunStep,
    SendSignal,
    SignalWaitNode,
    SleepNode,
    StartChild,
    StartStep,
    StartStepList,
    StopSteps,
    TaskNode,
    Work,
)
from tests.e2e.generated.case import (
    Sleep as SleepStmt,
)
from tests.e2e.generated.case import (
    WaitAll as WaitAllStmt,
)
from tests.e2e.generated.case import (
    WaitAllList as WaitAllListStmt,
)
from tests.e2e.generated.case import (
    WaitFirst as WaitFirstStmt,
)
from tests.e2e.generated.checks import PROCESS_LOSS_CODES, fired_faults
from tests.e2e.generated.palette_spec import CRASH_POINTS, RETRY_SPECS, PaletteTask
from tests.e2e.generated.tasks import FANOUT_PLACES
from tests.e2e.generated.validate import iter_runs

Observation = Mapping[str, Any]
"""The observation of `observe.py`: JSON data with the schema in its docstring."""
Pair = tuple[str, str]
"""One `(dimension, value)` pair of the catalog."""
Site = frozenset[Pair]
"""The pairs of one occurrence in a case, with the case-wide pairs."""

PRODUCIBLE: Final[Mapping[str, frozenset[str]]] = {
    'form': frozenset({'task', 'graph', 'durable'}),
    'edge': frozenset({'graph>task', 'graph>graph', 'graph>durable', 'durable>task', 'durable>inline', 'durable>dbstep', 'durable>durable', 'durable>graph'}),
    'child_end': frozenset({'completed', 'declared_error', 'system_failure', 'cancelled', 'end_join_not_met', 'skipped'}),
    'link': frozenset({'node', 'waited', 'start_cancel', 'start_keep'}),
    'parent_end': frozenset({'return_open'}),
    'depth': frozenset({'d1', 'd2', 'd3', 'limit'}),
    'step': frozenset({'sleep', 'wait_first', 'wait_all', 'stop_steps'}),
    'wait': frozenset({'signal', 'sleep', 'child_end', 'pending_step'}),
    'delivery': frozenset({'delivered', 'buffered', 'match_key', 'dedup_duplicate', 'buffer_full', 'to_ended', 'not_consumed'}),
    'placement': frozenset({'caller_start', 'graph_node', 'graph_child_node', 'durable_step', 'inline_step', 'dbstep', 'child_start', 'step_start'}),
    'retry': frozenset({'none', 'on_declared', 'on_loss', 'exhausted', 'exponential'}),
    'limit': frozenset({'wait', 'per_creating_run'}),
    'mode': frozenset({'isolated', 'shared_async', 'shared_thread', 'mixed'}),
    'work': frozenset({'task_body', 'durable_wake_up', 'graph_wake_up', 'inline_step', 'dbstep'}),
    'fault': frozenset({'crash_points', 'kill_child_body'}),
    'control': frozenset({'stop_steps'}),
    'data': frozenset({'node_bindings'}),
}
"""The catalog values that `exercised` can give. Every other value of the catalog needs a feature that the grammar does not have
(deadlines, keys, schedules, versions, hooks, commands, transactions and so on); a cell that needs one is a gap of the grammar."""

CHILD_PROCESS_POINT: Final = 'CHILD_PROCESS_DIES_IN_BODY'
DECLARED_ATTEMPT_END: Final = 'failed'
LOST_ATTEMPT_END: Final = 'ended_by_horsies'


class CatalogReadError(Exception):
    """The catalog file cannot be read as a catalog: names the file or the cell, and the cause."""

    def __init__(self, subject: str, cause: str) -> None:
        super().__init__(f'{subject}: {cause}')
        self.subject = subject
        self.cause = cause


@dataclass(frozen=True, slots=True)
class CatalogCell:
    """One required cell. `whole_case`: a higher-order cell, reached by the union of the sites of a case."""

    id: str
    needs: frozenset[Pair]
    whole_case: bool


@dataclass(frozen=True, slots=True)
class Catalog:
    """The dimensions (value sets) and the required cells of `catalog.toml`."""

    dimensions: Mapping[str, frozenset[str]]
    cells: tuple[CatalogCell, ...]


def _table(data: Mapping[str, object], key: str, where: str) -> object:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    if key not in data:
        raise CatalogReadError(where, f'has no `{key}`')
    return data[key]


def load_catalog(path: Path) -> Catalog:
    """Reads the dimensions, the rule cells and the higher-order cells. Raises `CatalogReadError`."""
    try:
        with path.open('rb') as handle:
            data: dict[str, object] = tomllib.load(handle)  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    except (OSError, tomllib.TOMLDecodeError) as failure:
        raise CatalogReadError(str(path), f'cannot be read: {failure}') from failure
    # SAFETY: a catalog file has this shape; the tested catalog is the boundary that rejects another shape.
    dimension_specs = cast('Mapping[str, Mapping[str, object]]', _table(data, 'dimensions', str(path)))
    dimensions = {}
    for name, spec in dimension_specs.items():
        # SAFETY: a catalog dimension lists its values as text.
        dimensions[name] = frozenset(cast('list[str]', _table(spec, 'values', f'dimension {name}')))
    cells: list[CatalogCell] = []
    # SAFETY: a catalog file lists its rules as mappings with an id, dimension names and cells.
    rules = cast('list[Mapping[str, object]]', _table(data, 'rules', str(path)))
    for rule in rules:
        # SAFETY: a catalog rule names its id, its dimensions and its cells as text.
        rule_id = cast('str', rule['id'])
        # SAFETY: a catalog rule names its dimensions as text.
        names = cast('list[str]', rule['dims'])
        # SAFETY: a catalog rule lists its cells as text.
        rule_cells = cast('list[str]', rule['cells'])
        for text in rule_cells:
            values = text.split('|')
            if len(values) != len(names):
                raise CatalogReadError(f'{rule_id}:{text}', f'has {len(values)} values for {len(names)} dimensions')
            cells.append(CatalogCell(f'{rule_id}:{text}', frozenset(zip(names, values, strict=True)), False))
    # SAFETY: a catalog file lists its higher-order cells as mappings with an id and needs.
    xcells = cast('list[Mapping[str, object]]', _table(data, 'xcells', str(path)))
    for xcell in xcells:
        # SAFETY: a higher-order cell maps each dimension name to its text values.
        needs = cast('Mapping[str, list[str]]', xcell['needs'])
        pairs = frozenset((name, value) for name, values in needs.items() for value in values)
        # SAFETY: a higher-order cell names its id as text.
        cells.append(CatalogCell(cast('str', xcell['id']), pairs, True))
    for cell in cells:
        for name, value in cell.needs:
            if name not in dimensions or value not in dimensions[name]:
                raise CatalogReadError(cell.id, f'{name}={value} is not a value of the catalog')
    return Catalog(dimensions, tuple(cells))


# --- The outcome of exercised ---------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Exercise:
    """What one case did. `armed` and `fired` are the crash points of its faults, one entry per fault."""

    sites: tuple[Site, ...]
    armed: tuple[str, ...]
    fired: tuple[str, ...]

    def values(self) -> frozenset[Pair]:
        return frozenset(pair for site in self.sites for pair in site)

    def cells(self, catalog: Catalog) -> frozenset[str]:
        """The ids of the cells that this case reached."""
        union = self.values()
        return frozenset(
            cell.id
            for cell in catalog.cells
            if (cell.needs <= union if cell.whole_case else any(cell.needs <= site for site in self.sites))
        )


# --- Reading one observation ----------------------------------------------------------------------------------


def child_end_of(end: Mapping[str, Any]) -> str | None:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    """The catalog value `child_end` of an end in the form of `model.end_json`; `None` while the run is open."""
    match end['end']:
        case 'COMPLETED':
            return 'completed'
        case 'CANCELLED':
            return 'cancelled'
        case 'OPEN' | 'UNREADABLE':
            return None
        case 'FAILED':
            return _child_end_of_view(end['view']['class'])
        case other:
            raise AssertionError(f'an end of kind {other!r} has no child_end value')


_CHILD_END_OF_VIEW: Final[Mapping[str, str]] = {
    'declared_error': 'declared_error',
    'system_failure': 'system_failure',
    'outcome_returned': 'system_failure',
    'end_join_not_met': 'end_join_not_met',
    'cancelled': 'cancelled',
    'skipped': 'skipped',
}


def _child_end_of_view(view_class: str) -> str | None:
    return _CHILD_END_OF_VIEW.get(view_class)


def retry_values(palette_task: PaletteTask, attempts: Sequence[Mapping[str, Any]]) -> frozenset[str]:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    """The catalog values `retry` that the attempts of one task run show. `attempts` is in attempt order."""
    spec = RETRY_SPECS[palette_task]
    if not attempts:
        return frozenset()
    found: set[str] = set()
    if not spec.retry_on:
        found.add('none')
    last_completed = attempts[-1]['end'] == 'completed'
    for before, after in zip(attempts, attempts[1:], strict=False):
        if 'DECLARED' in spec.retry_on and before['end'] == DECLARED_ATTEMPT_END and last_completed:
            found.add('on_declared')
        if 'LOSS' in spec.retry_on and before['end'] == LOST_ATTEMPT_END and before.get('code') in PROCESS_LOSS_CODES and after['n'] > before['n'] and last_completed:
            found.add('on_loss')
    if spec.max_attempts > 1 and len(attempts) == spec.max_attempts and not last_completed:
        found.add('exhausted')
    if palette_task == 'gen_task_exponential' and len(attempts) >= 3:
        found.add('exponential')
    return frozenset(found)


def _pairs(dimension: str, values: Iterable[str]) -> frozenset[Pair]:
    return frozenset((dimension, value) for value in values)


def _case_wide(case: Case, observation: Observation) -> Site:
    fired = fired_faults(dict(observation))
    pairs: set[Pair] = {('mode', case.mode)}
    if fired:
        pairs.add(('fault', 'crash_points'))
    if any(f['point'] == CHILD_PROCESS_POINT for f in fired):
        pairs.add(('fault', 'kill_child_body'))
    return frozenset(pairs)


def _depth_site(case: Case, observation: Observation) -> Site:
    runs: Mapping[str, Any] = observation['runs']  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    deepest = max((depth for run, depth in iter_runs(case.program) if run.path in runs), default=1)
    values = [name for floor, name in ((2, 'd1'), (3, 'd2'), (4, 'd3'), (ENGINE_RUN_DEPTH_LIMIT, 'limit')) if deepest >= floor]
    return _pairs('depth', values)


# --- Sites of the program tree --------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class _Context:
    """What every site of one case shares."""

    observation: Observation
    wide: Site

    def site(self, *parts: frozenset[Pair]) -> Site:
        return frozenset().union(self.wide, *parts)

    def run(self, path: str) -> Mapping[str, Any] | None:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
        return self.observation['runs'].get(path)

    def work(self, path: str) -> Mapping[str, Any] | None:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
        return self.observation['works'].get(path)


def _step_kinds(run: Mapping[str, Any]) -> frozenset[str]:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    return frozenset(str(event['kind']) for event in run['steps'] or [] if 'kind' in event)


def _skipped_nodes(run: Mapping[str, Any]) -> frozenset[str]:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    return frozenset(str(event['node']) for event in run['steps'] or [] if event['event'] == 'StepSkipped')


def _end_pairs(end: Mapping[str, Any]) -> frozenset[Pair]:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    value = child_end_of(end)
    return frozenset() if value is None else frozenset({('child_end', value)})


def _work_site(ctx: _Context, work: Work, edge: str, placement: str, kind: str, extra: frozenset[Pair]) -> Site | None:
    """The site of one task run that the case made (`None`: the run does not exist in the observation)."""
    record = ctx.work(work.path)
    if record is None:
        return None
    attempts = record['attempts'] or []
    return ctx.site(
        frozenset({('form', 'task'), ('edge', edge), ('placement', placement), ('work', kind)}),
        _end_pairs(record['end']),
        _pairs('retry', retry_values(work.palette_task, attempts)),
        _stopped_pairs(record),
        extra,
    )


def _stopped_pairs(record: Mapping[str, Any]) -> frozenset[Pair]:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    view = record['view']
    return frozenset({('control', 'stop_steps')}) if view == {'class': 'cancelled', 'cause': 'stopped'} else frozenset()


def _skipped_node_site(ctx: _Context, edge: str, placement: str) -> Site:
    return ctx.site(frozenset({('edge', edge), ('placement', placement), ('child_end', 'skipped')}))


def _step_work_pairs(work: Work, kind: Literal['queued', 'inline', 'database']) -> tuple[str, str, str]:
    """The edge, the placement and the work kind of a durable step."""
    match kind:
        case 'queued':
            return 'durable>task', 'durable_step', 'task_body'
        case 'inline':
            return 'durable>inline', 'inline_step', 'inline_step'
        case 'database':
            return 'durable>dbstep', 'dbstep', 'dbstep'


def _durable_work_sites(ctx: _Context, run: Durable) -> list[Site]:
    sites: list[Site | None] = []
    for stmt in run.body:
        match stmt:
            case RunStep(kind=kind, work=work):
                edge, placement, work_kind = _step_work_pairs(work, kind)
                sites.append(_work_site(ctx, work, edge, placement, work_kind, frozenset()))
            case StartStep(work=work):
                sites.append(_work_site(ctx, work, 'durable>task', 'durable_step', 'task_body', frozenset({('placement', 'step_start')})))
            case StartStepList(works=works, limit=limit):
                limits = {'per_creating_run'} if limit == 'per_creating_run' else set()
                if limit == 'per_creating_run' and len(works) > FANOUT_PLACES:
                    limits.add('wait')
                for work in works:
                    sites.append(_work_site(ctx, work, 'durable>task', 'durable_step', 'task_body', frozenset({('placement', 'step_start')}) | _pairs('limit', limits)))
            case _:
                pass
    return [site for site in sites if site is not None]


def _graph_work_sites(ctx: _Context, run: Graph, skipped: frozenset[str]) -> list[Site]:
    sites: list[Site] = []
    for node in run.nodes:
        if not isinstance(node, TaskNode):
            continue
        extra = frozenset({('data', 'node_bindings')}) if node.bind else frozenset()
        site = _work_site(ctx, node.work, 'graph>task', 'graph_node', 'task_body', extra)
        if site is not None:
            sites.append(site)
        elif node.id in skipped:
            sites.append(_skipped_node_site(ctx, 'graph>task', 'graph_node'))
    return sites


def _label_kinds(run: Durable) -> dict[str, Literal['step', 'list', 'child']]:
    found: dict[str, Literal['step', 'list', 'child']] = {}
    for stmt in run.body:
        match stmt:
            case StartStep(label=label):
                found[label] = 'step'
            case StartStepList(label=label):
                found[label] = 'list'
            case StartChild(label=label):
                found[label] = 'child'
            case _:
                pass
    return found


def _wait_value(kind: Literal['step', 'list', 'child']) -> str:
    return 'child_end' if kind == 'child' else 'pending_step'


def _durable_step_sites(ctx: _Context, run: Durable, record: Mapping[str, Any]) -> list[Site]:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    """One site per journal step of the durable run that the engine recorded and the body makes. The recorded kind says that
    the run reached a step of this kind; the statements of that type give their waits."""
    kinds = _step_kinds(record)
    labels = _label_kinds(run)
    base = frozenset({('form', 'durable')})
    sites: list[Site] = []
    for stmt in run.body:
        match stmt:
            case SleepStmt() if 'SLEEP' in kinds:
                sites.append(ctx.site(base, frozenset({('step', 'sleep'), ('wait', 'sleep')})))
            case WaitFirstStmt(members=members) if 'WAIT_FOR_FIRST' in kinds:
                waits = {('wait', 'signal') if isinstance(m, ArrivalMember) else ('wait', _wait_value(labels[m.label])) for m in members}
                sites.append(ctx.site(base, frozenset({('step', 'wait_first')}), frozenset(waits)))
            case WaitAllStmt(labels=names) if 'WAIT_FOR_ALL' in kinds:
                sites.append(ctx.site(base, frozenset({('step', 'wait_all')}), _pairs('wait', {_wait_value(labels[n]) for n in names})))
            case WaitAllListStmt(label=name) if 'WAIT_FOR_ALL' in kinds:
                sites.append(ctx.site(base, frozenset({('step', 'wait_all'), ('wait', _wait_value(labels[name]))})))
            case StopSteps() if 'STOP_STEPS' in kinds:
                sites.append(ctx.site(base, frozenset({('step', 'stop_steps'), ('control', 'stop_steps')})))
            case _:
                pass
    return sites


def _graph_step_sites(ctx: _Context, run: Graph, record: Mapping[str, Any]) -> list[Site]:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    kinds = _step_kinds(record)
    base = frozenset({('form', 'graph')})
    sites: list[Site] = []
    for node in run.nodes:
        if isinstance(node, SignalWaitNode) and 'SIGNAL_WAIT' in kinds:
            sites.append(ctx.site(base, frozenset({('wait', 'signal')})))
        if isinstance(node, SleepNode) and 'SLEEP' in kinds:
            sites.append(ctx.site(base, frozenset({('wait', 'sleep')})))
    return sites


Link = Literal['root', 'node', 'waited', 'start_cancel', 'start_keep']


def _released_open(parent: Mapping[str, Any], child: Mapping[str, Any], link: Link) -> bool:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    """The parent returned while this started child was open: a cancelled child that the parent's end cancelled, or a child that
    the parent's history says it released."""
    match link:
        case 'start_cancel':
            return child['end'] == {'end': 'CANCELLED', 'cause': 'parent_ended'}
        case 'start_keep':
            return any(e['event'] == 'ChildStepKeptRunning' for e in parent['history'] or [])
        case 'root' | 'node' | 'waited':
            return False


def _run_site(ctx: _Context, run: Run, link: Link, parent: Run | None, parent_record: Mapping[str, Any] | None) -> Site | None:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    record = ctx.run(run.path)
    if record is None:
        return None
    form = 'durable' if isinstance(run, Durable) else 'graph'
    pairs: set[Pair] = {('form', form), ('work', 'durable_wake_up' if form == 'durable' else 'graph_wake_up')}
    match link:
        case 'root':
            pairs.add(('placement', 'caller_start'))
        case 'node':
            pairs |= {('placement', 'graph_child_node'), ('link', 'node'), ('edge', f'graph>{form}')}
        case 'waited' | 'start_cancel' | 'start_keep':
            pairs |= {('placement', 'child_start'), ('link', link), ('edge', f'durable>{form}')}
    if parent is not None and parent_record is not None and _released_open(parent_record, record, link):
        pairs.add(('parent_end', 'return_open'))
    return ctx.site(frozenset(pairs), _end_pairs(record['end']))


def _child_links(run: Run) -> list[tuple[Run, Link]]:
    match run:
        case Durable(body=body):
            links: list[tuple[Run, Link]] = []
            for stmt in body:
                match stmt:
                    case RunChild(child=child):
                        links.append((child, 'waited'))
                    case StartChild(child=child, at_parent_end=at_end):
                        links.append((child, 'start_cancel' if at_end == 'CANCEL' else 'start_keep'))
                    case _:
                        pass
            return links
        case Graph(nodes=nodes):
            return [(n.child, 'node') for n in nodes if isinstance(n, ChildNode)]


def _tree_sites(ctx: _Context, run: Run, link: Link, parent: Run | None, parent_record: Mapping[str, Any] | None) -> list[Site]:  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    record = ctx.run(run.path)
    if record is None:
        return []
    sites: list[Site] = []
    own = _run_site(ctx, run, link, parent, parent_record)
    if own is not None:
        sites.append(own)
    match run:
        case Durable():
            sites += _durable_work_sites(ctx, run)
            sites += _durable_step_sites(ctx, run, record)
        case Graph():
            skipped = _skipped_nodes(record)
            sites += _graph_work_sites(ctx, run, skipped)
            sites += _graph_step_sites(ctx, run, record)
            for node in run.nodes:
                if isinstance(node, ChildNode) and node.id in skipped and ctx.run(node.child.path) is None:
                    sites.append(_skipped_node_site(ctx, f'graph>{"durable" if isinstance(node.child, Durable) else "graph"}', 'graph_child_node'))
    for child, child_link in _child_links(run):
        sites += _tree_sites(ctx, child, child_link, run, record)
    return sites


# --- Sites of the outside signals -----------------------------------------------------------------------------

_DELIVERY_VALUE: Final[Mapping[str, str | None]] = {
    'delivered': 'delivered',
    'buffered': 'buffered',
    'duplicate': 'dedup_duplicate',
    'buffer_full': 'buffer_full',
    'run_ended': 'to_ended',
    'not_sent': None,
}


def _snake(name: str) -> str:
    return ''.join(f'_{c.lower()}' if c.isupper() and i else c.lower() for i, c in enumerate(name))


def _event_sites(ctx: _Context, case: Case) -> list[Site]:
    sites: list[Site] = []
    for report, event in zip(ctx.observation['events'], case.events, strict=True):
        kind = event.kind
        assert isinstance(kind, SendSignal)
        target = ctx.run(kind.path)
        value = _DELIVERY_VALUE[report['outcome']]
        if target is None or value is None:
            continue
        pairs = {('form', str(target['form'])), ('delivery', value)}
        if kind.match_key is not None and value == 'delivered':
            pairs.add(('delivery', 'match_key'))
        if value in {'delivered', 'buffered'} and any(
            e['event'] == 'SignalNotConsumedAtEnd' and e.get('signal') == _snake(kind.signal) for e in target['history'] or []
        ):
            pairs.add(('delivery', 'not_consumed'))
        sites.append(ctx.site(frozenset(pairs)))
    return sites


def exercised(case: Case, observation: Observation) -> Exercise:
    """The sites that `case` made, read from the case text and the observation of its run."""
    wide = _case_wide(case, observation)
    ctx = _Context(observation, wide)
    sites = _tree_sites(ctx, case.program, 'root', None, None) + _event_sites(ctx, case)
    sites.append(ctx.site(_depth_site(case, observation)))
    faults: list[Mapping[str, Any]] = list(observation['faults'])  # SAFETY: an observation or a coverage record: a JSON object with text keys and values of any JSON type that the functions read by key
    return Exercise(
        tuple(sites),
        tuple(f['point'] for f in faults if f['armed_at_step'] is not None),
        tuple(f['point'] for f in fired_faults(dict(observation))),
    )


# --- The report over many cases -------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CaseCoverage:
    """The record of one seed. `observed=False`: the case left the time grid or the engine refused a step; it counts for no value."""

    seed: int
    observed: bool
    note: str
    values: tuple[Pair, ...]
    cells: tuple[str, ...]
    armed: tuple[str, ...]
    fired: tuple[str, ...]


def record_of(seed: int, case: Case, observation: Observation, catalog: Catalog) -> CaseCoverage:
    """The record of an observed case."""
    done = exercised(case, observation)
    return CaseCoverage(seed, True, '', tuple(sorted(done.values())), tuple(sorted(done.cells(catalog))), done.armed, done.fired)


def not_observed(seed: int, note: str) -> CaseCoverage:
    return CaseCoverage(seed, False, note, (), (), (), ())


@dataclass(frozen=True, slots=True)
class CoverageReport:
    """Counts over a set of records: cases that reached each value, each cell, and the faults armed and fired per point."""

    seeds: int
    observed: int
    not_observed: tuple[tuple[int, str], ...]
    value_cases: Mapping[Pair, int]
    cell_cases: Mapping[str, int]
    armed: Mapping[str, int]
    fired: Mapping[str, int]


def build_report(records: Iterable[CaseCoverage]) -> CoverageReport:
    listed = list(records)
    seen = [r for r in listed if r.observed]
    value_cases: Counter[Pair] = Counter(pair for r in seen for pair in set(r.values))
    cell_cases: Counter[str] = Counter(cell for r in seen for cell in set(r.cells))
    return CoverageReport(
        len(listed),
        len(seen),
        tuple((r.seed, r.note) for r in listed if not r.observed),
        dict(value_cases),
        dict(cell_cases),
        dict(Counter(p for r in seen for p in r.armed)),
        dict(Counter(p for r in seen for p in r.fired)),
    )


@dataclass(frozen=True, slots=True)
class GrammarGap:
    """A cell that needs a value that the grammar cannot make. `missing`: those values."""

    cell: str
    missing: tuple[Pair, ...]


@dataclass(frozen=True, slots=True)
class CoverageGaps:
    """What the report did not reach.

    - `grammar`: cells that need a value outside `PRODUCIBLE` (a feature that the grammar does not have).
    - `unreached`: cells whose values are all producible and that no case reached: the list to act on.
    - `values_unreached`: producible values that no case reached.
    - `crash_points_unfired`: crash points that no case fired; `crash_points_unarmed`: that no case armed.
    """

    grammar: tuple[GrammarGap, ...]
    unreached: tuple[str, ...]
    values_unreached: tuple[Pair, ...]
    crash_points_unfired: tuple[str, ...]
    crash_points_unarmed: tuple[str, ...]


def coverage_gaps(catalog: Catalog, report: CoverageReport) -> CoverageGaps:
    grammar: list[GrammarGap] = []
    unreached: list[str] = []
    for cell in catalog.cells:
        if report.cell_cases.get(cell.id, 0) > 0:
            continue
        missing = tuple(sorted(p for p in cell.needs if p[1] not in PRODUCIBLE.get(p[0], frozenset())))
        if missing:
            grammar.append(GrammarGap(cell.id, missing))
        else:
            unreached.append(cell.id)
    values = tuple((d, v) for d, vs in sorted(PRODUCIBLE.items()) for v in sorted(vs) if report.value_cases.get((d, v), 0) == 0)
    return CoverageGaps(
        tuple(grammar),
        tuple(unreached),
        values,
        tuple(p for p in CRASH_POINTS if report.fired.get(p, 0) == 0),
        tuple(p for p in CRASH_POINTS if report.armed.get(p, 0) == 0),
    )
