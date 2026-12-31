# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
# pyright: reportPrivateUsage=false
"""Invalid programs: mutations of valid generated graphs, each with the exact refusal the spec gives (design 1.7).

A mutation takes a valid generated `Graph` and gives a graph with ONE defect. The same mutated graph meets the engine at two
places, and each place has its own expectation:

- **check and create:** the mutated graph is the `check_inputs` of the palette graph. `perennial.check` and
  `TestRuntime.create` refuse it with `CheckProblemCode` values (`CheckExpectation`).
- **start:** the mutated graph is the input of a run on the VALID palette. The start is accepted; the first wake-up builds
  the graph, the core refuses the build and quarantines the run (`GRAPH_BUILD_REFUSED` with the `GraphValidationProblem`
  codes in its detail) or a node target is not registered (`STEP_START_DEPLOYMENT_PROBLEM`), or the start itself is refused
  (`StartExpectation`).

Every mutation adds its own nodes with the id `inv0`, `inv1`, ... (generated ids are `n<k>`), keeps the end join valid for
everything it does not mutate, and so gives one problem. The expectations come from the source of truth: the check codes from
`core/src/check/rules/graphs.rs` (`route_of`), the start codes from `GraphValidationProblem::code()`.

Definition mutations (a task, a workflow or a body with one defect) are in `invalid_definitions.py`; the lists that tell which
variants and codes the mutations meet are in `invalid_catalog.py`.
"""

from __future__ import annotations

import dataclasses
import os
import re
from collections import Counter
from dataclasses import dataclass
from typing import Callable, Final, Literal

import perennial
from tests.e2e.generated.bounds import IDLE_STEPS
from tests.e2e.generated.case import (
    AllOf,
    AnyOf,
    Graph,
    GraphEnd,
    Join,
    JoinNode,
    Node,
    OutcomeOf,
    QuorumOf,
    Ref,
    ScriptOk,
    SignalWaitNode,
    SleepNode,
    TaskNode,
    ValueOf,
    Work,
)
from tests.e2e.generated.check_inputs import CHECK_INPUTS
from tests.e2e.generated.generate import generate
from tests.e2e.generated.palette import Palette, palette_with
from tests.e2e.generated.program_text import run_input
from tests.e2e.scenarios import ledger

# --- What a mutation expects -----------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Refuses:
    """`perennial.check` and `create` refuse with exactly these `CheckProblemCode` values (a set: one code can repeat)."""

    codes: frozenset[str]


@dataclass(frozen=True, slots=True)
class Panics:
    """Open defect: `perennial.check` raises a `PerennialDefect` that says `the core panicked`, because the core routes this
    problem as a client defect (`route_of` gives `ClientDefect`) while the Python builder can make it. `reason` names the
    defect. When the check gives a code, the test fails and the expectation becomes `Refuses`."""

    reason: str


@dataclass(frozen=True, slots=True)
class Passes:
    """`perennial.check` and `create` accept the program. `findings`: the codes of the findings that the passed check lists
    (exact set; a finding does not refuse the program)."""

    findings: frozenset[str] = frozenset()


CheckExpectation = Refuses | Panics | Passes


@dataclass(frozen=True, slots=True)
class StartQuarantined:
    """The run starts and its first wake-up quarantines it with `reason`. `codes`: the problem codes in the detail of a
    `GRAPH_BUILD_REFUSED` quarantine (exact set; empty for another reason). `detail_part`: a text that the detail holds."""

    reason: Literal['GRAPH_BUILD_REFUSED', 'WORKFLOW_CODE_RAISED', 'STEP_START_DEPLOYMENT_PROBLEM']
    codes: frozenset[str]
    detail_part: str


@dataclass(frozen=True, slots=True)
class StartNotStarted:
    """The start call itself is refused with `NotStarted` and this deploy code."""

    deploy_code: str


StartExpectation = StartQuarantined | StartNotStarted


@dataclass(frozen=True, slots=True)
class GraphMutation:
    """One defect applied to a valid graph. `other_targets_without`: palette tasks that the graph version does not list in
    `other_targets` (both places use the same palette)."""

    name: str
    apply: Callable[[Graph], Graph]
    check: CheckExpectation
    start: StartExpectation
    other_targets_without: frozenset[str]


# --- Building blocks ---------------------------------------------------------------------------------------------------

NEW_ID: Final = 'inv0'
SECOND_NEW_ID: Final = 'inv1'
NODE_ID_MAX_BYTES: Final = 255
"""`GRAPH_NODE_ID_MAX_BYTES` of the core (`graph_runtime.rs`): the longest node id."""
MATCH_KEY_MAXIMUM_BYTES: Final = 255
"""`MATCH_KEY_PLAIN_MAXIMUM` of the core (`core/model/src/core/value_codec.rs`)."""
NODE_COUNT_MAXIMUM: Final = 10_000
"""`GRAPH_NODE_COUNT_MAXIMUM` of the core (`core/model/src/core/defaults.rs`)."""
STORED_VALUE_LIMIT_BYTES: Final = 8_388_608
"""The default cluster stored value limit (`DEFAULT_STORED_VALUE_LIMIT_BYTES`): a static node input above it is refused."""


def output_node(graph: Graph) -> Node:
    """The node that the end of the graph names as its output."""
    for node in graph.nodes:
        if node.id == graph.end.output:
            return node
    raise AssertionError(f'{graph.path}: the output {graph.end.output} is no node of the graph')


def after_output(graph: Graph) -> AllOf:
    """A `waits_for` that holds when the output node completed."""
    return AllOf((Ref(output_node(graph).id, False),))


def with_nodes(graph: Graph, nodes: tuple[Node, ...], covered: tuple[str, ...]) -> Graph:
    """`graph` with `nodes` added and the nodes of `covered` added to its end join (an all-of join: the end join of a valid
    graph requires its output, so it is an all-of or a join with one member)."""
    refs = (*graph.end.completes_when.refs, *(Ref(node_id, False) for node_id in covered))
    return dataclasses.replace(
        graph, nodes=(*graph.nodes, *nodes), end=dataclasses.replace(graph.end, completes_when=AllOf(refs))
    )


def with_sink(graph: Graph, node: Node) -> Graph:
    """`graph` with one more node that nothing waits for, covered by the end join."""
    return with_nodes(graph, (node,), (node.id,))


def plain_task(node_id: str, waits_for: AllOf | None, bind: tuple[ValueOf | OutcomeOf, ...]) -> TaskNode:
    return TaskNode(
        id=node_id,
        work=Work(path=node_id, palette_task='gen_task_none', script=(ScriptOk(),)),
        waits_for=waits_for,
        bind=bind,
    )


def sleep_after_output(graph: Graph, node_id: str, units: int) -> SleepNode:
    return SleepNode(id=node_id, units=units, waits_for=after_output(graph))


# --- The mutations -----------------------------------------------------------------------------------------------------


def duplicate_node_id(graph: Graph) -> Graph:
    """Two sleeps with one id: the second waits for the first (so the first is no sink), the end join names the id."""
    first = sleep_after_output(graph, NEW_ID, 1)
    second = SleepNode(id=NEW_ID, units=1, waits_for=AllOf((Ref(NEW_ID, False),)))
    return with_nodes(graph, (first, second), (NEW_ID,))


def empty_node_id(graph: Graph) -> Graph:
    return with_sink(graph, sleep_after_output(graph, '', 1))


def long_node_id(graph: Graph) -> Graph:
    return with_sink(graph, sleep_after_output(graph, 'x' * (NODE_ID_MAX_BYTES + 1), 1))


def quorum_of_zero(graph: Graph) -> Graph:
    return with_sink(graph, JoinNode(id=NEW_ID, join=QuorumOf(0, (Ref(output_node(graph).id, False),))))


def quorum_above_members(graph: Graph) -> Graph:
    return with_sink(graph, JoinNode(id=NEW_ID, join=QuorumOf(2, (Ref(output_node(graph).id, False),))))


def value_of_a_node_that_is_not_a_dependency(graph: Graph) -> Graph:
    return with_sink(graph, plain_task(NEW_ID, None, (ValueOf(output_node(graph).id),)))


def value_of_a_node_not_required_to_succeed(graph: Graph) -> Graph:
    """The node waits for the output node to END (not to complete) and binds its value."""
    output = output_node(graph).id
    return with_sink(graph, plain_task(NEW_ID, AllOf((Ref(output, True),)), (ValueOf(output),)))


def outcome_of_a_node_that_is_not_a_dependency(graph: Graph) -> Graph:
    return with_sink(graph, plain_task(NEW_ID, None, (OutcomeOf(output_node(graph).id),)))


def sink_outside_the_end_join(graph: Graph) -> Graph:
    return dataclasses.replace(graph, nodes=(*graph.nodes, sleep_after_output(graph, NEW_ID, 1)))


def output_not_required_by_the_end_join(graph: Graph) -> Graph:
    """The end join only needs each node to END. A node that must complete can require the output node through its own join."""
    ended = tuple(Ref(ref.node, True) for ref in graph.end.completes_when.refs)
    return dataclasses.replace(graph, end=dataclasses.replace(graph.end, completes_when=AllOf(ended)))


def sleep_of_zero(graph: Graph) -> Graph:
    return with_sink(graph, sleep_after_output(graph, NEW_ID, 0))


def signal_wait_of_zero(graph: Graph) -> Graph:
    return with_sink(graph, SignalWaitNode(NEW_ID, 'GenNote', None, 0, after_output(graph)))


def signal_wait_with_a_match_key_above_the_maximum(graph: Graph) -> Graph:
    return with_sink(graph, SignalWaitNode(NEW_ID, 'GenNote', 'k' * (MATCH_KEY_MAXIMUM_BYTES + 1), 1, after_output(graph)))


def too_many_nodes(graph: Graph) -> Graph:
    """A chain of sleeps that makes the graph hold one node more than the maximum."""
    previous = output_node(graph).id
    chain: list[Node] = []
    for index in range(NODE_COUNT_MAXIMUM + 1 - len(graph.nodes) + 1):
        node_id = f'inv{index}'
        chain.append(SleepNode(id=node_id, units=1, waits_for=AllOf((Ref(previous, False),))))
        previous = node_id
    return with_nodes(graph, tuple(chain), (previous,))


def node_input_above_the_stored_limit(graph: Graph) -> Graph:
    """A node whose static input (its path text) is one byte above the cluster stored value limit."""
    work = Work(path='x' * (STORED_VALUE_LIMIT_BYTES + 1), palette_task='gen_task_none', script=(ScriptOk(),))
    node = TaskNode(id=NEW_ID, work=work, waits_for=after_output(graph), bind=())
    return with_sink(graph, node)


def dependency_on_a_node_that_is_not_there_yet(graph: Graph) -> Graph:
    """A `waits_for` that names a node the builder has not made: the builder raises."""
    return with_sink(graph, plain_task(NEW_ID, AllOf((Ref('missing', False),)), ()))


def dependency_named_twice(graph: Graph) -> Graph:
    output = Ref(output_node(graph).id, False)
    return with_sink(graph, SleepNode(id=NEW_ID, units=1, waits_for=AllOf((output, output))))


def end_join_member_named_twice(graph: Graph) -> Graph:
    refs = graph.end.completes_when.refs
    return dataclasses.replace(graph, end=dataclasses.replace(graph.end, completes_when=AllOf((*refs, refs[0]))))


def output_that_has_no_value(graph: Graph) -> Graph:
    """The output of the graph is a sleep."""
    mutated = with_sink(graph, sleep_after_output(graph, NEW_ID, 1))
    return dataclasses.replace(mutated, end=GraphEnd(NEW_ID, mutated.end.completes_when))


def value_of_a_node_that_has_no_value(graph: Graph) -> Graph:
    """A task binds the value of a sleep that it waits for."""
    sleep = sleep_after_output(graph, NEW_ID, 1)
    binder = plain_task(SECOND_NEW_ID, AllOf((Ref(NEW_ID, False),)), (ValueOf(NEW_ID),))
    return with_nodes(graph, (sleep, binder), (SECOND_NEW_ID,))


def join_node_with_no_member(graph: Graph) -> Graph:
    return with_sink(graph, JoinNode(id=NEW_ID, join=AllOf(())))


def end_join_with_no_member(graph: Graph) -> Graph:
    return dataclasses.replace(graph, end=dataclasses.replace(graph.end, completes_when=AllOf(())))


def node_of_a_task_that_the_version_does_not_list(graph: Graph) -> Graph:
    work = Work(path=NEW_ID, palette_task='gen_task_fanout', script=(ScriptOk(),))
    return with_sink(graph, TaskNode(id=NEW_ID, work=work, waits_for=after_output(graph), bind=()))


def node_on_a_queue_that_the_definitions_do_not_have(graph: Graph) -> Graph:
    node = plain_task(NEW_ID, after_output(graph), ())
    return with_sink(graph, dataclasses.replace(node, queue='not_in_definitions'))


NONE_OMITTED: Final[frozenset[str]] = frozenset()


def refused_at_build(*codes: str) -> StartQuarantined:
    return StartQuarantined('GRAPH_BUILD_REFUSED', frozenset(codes), '')


def check_refuses(*codes: str) -> Refuses:
    return Refuses(frozenset(codes))


def mutation(
    name: str,
    apply: Callable[[Graph], Graph],
    check: CheckExpectation,
    start: StartExpectation,
    other_targets_without: frozenset[str] = NONE_OMITTED,
) -> GraphMutation:
    return GraphMutation(name, apply, check, start, other_targets_without)


def _structure_mutations() -> tuple[GraphMutation, ...]:
    return (
        mutation('duplicate_node_id', duplicate_node_id, check_refuses('NODE_ID_REPEATED'), refused_at_build('GRAPH_DUPLICATE_NODE_ID')),
        mutation('empty_node_id', empty_node_id, check_refuses('NODE_ID_INVALID'), refused_at_build('GRAPH_INVALID_NODE_ID')),
        mutation('long_node_id', long_node_id, check_refuses('NODE_ID_INVALID'), refused_at_build('GRAPH_INVALID_NODE_ID')),
        mutation('quorum_of_zero', quorum_of_zero, check_refuses('QUORUM_NOT_ABOVE_ZERO'), refused_at_build('GRAPH_QUORUM_NOT_ABOVE_ZERO')),
        mutation(
            'quorum_above_members',
            quorum_above_members,
            check_refuses('QUORUM_ABOVE_DEPENDENCY_COUNT'),
            refused_at_build('GRAPH_QUORUM_ABOVE_MEMBER_COUNT'),
        ),
        mutation(
            'sink_outside_the_end_join',
            sink_outside_the_end_join,
            check_refuses('SINK_NODE_NOT_IN_END_JOIN'),
            refused_at_build('SINK_NODE_NOT_IN_END_JOIN'),
        ),
        mutation(
            'output_not_required_by_the_end_join',
            output_not_required_by_the_end_join,
            check_refuses('OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN'),
            refused_at_build('OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN'),
        ),
        mutation('too_many_nodes', too_many_nodes, check_refuses('GRAPH_TOO_MANY_NODES'), refused_at_build('GRAPH_TOO_MANY_NODES')),
    )


def _binding_mutations() -> tuple[GraphMutation, ...]:
    return (
        mutation(
            'value_of_a_node_that_is_not_a_dependency',
            value_of_a_node_that_is_not_a_dependency,
            check_refuses('NODE_INPUT_NOT_A_DEPENDENCY'),
            refused_at_build('GRAPH_VALUE_BINDING_NOT_DEPENDENCY'),
        ),
        mutation(
            'value_of_a_node_not_required_to_succeed',
            value_of_a_node_not_required_to_succeed,
            check_refuses('NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR'),
            refused_at_build('GRAPH_VALUE_BINDING_NOT_GUARANTEED_SUCCEEDED'),
        ),
        mutation(
            'outcome_of_a_node_that_is_not_a_dependency',
            outcome_of_a_node_that_is_not_a_dependency,
            check_refuses('NODE_INPUT_NOT_A_DEPENDENCY'),
            refused_at_build('GRAPH_OUTCOME_BINDING_NOT_DEPENDENCY'),
        ),
        mutation(
            'value_of_a_node_that_has_no_value',
            value_of_a_node_that_has_no_value,
            check_refuses('NODE_VALUE_OF_NODE_WITHOUT_VALUE'),
            refused_at_build('GRAPH_VALUE_BINDING_OF_NODE_WITHOUT_VALUE'),
        ),
    )


def _timer_and_size_mutations() -> tuple[GraphMutation, ...]:
    return (
        mutation('sleep_of_zero', sleep_of_zero, check_refuses('DURATION_NOT_ABOVE_ZERO'), refused_at_build('GRAPH_TIMER_DURATION_NOT_POSITIVE')),
        mutation(
            'signal_wait_of_zero',
            signal_wait_of_zero,
            check_refuses('DURATION_NOT_ABOVE_ZERO'),
            refused_at_build('GRAPH_TIMER_DURATION_NOT_POSITIVE'),
        ),
        mutation(
            'signal_wait_with_a_match_key_above_the_maximum',
            signal_wait_with_a_match_key_above_the_maximum,
            check_refuses('SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE'),
            refused_at_build('SIGNAL_MATCH_KEY_SIZE_OUT_OF_RANGE'),
        ),
        mutation(
            'node_input_above_the_stored_limit',
            node_input_above_the_stored_limit,
            check_refuses('NODE_INPUT_TOO_LARGE'),
            StartNotStarted('VALUE_OVER_REGISTERED_LIMIT'),
        ),
    )


def _builder_and_definition_mutations() -> tuple[GraphMutation, ...]:
    return (
        mutation(
            'dependency_on_a_node_that_is_not_there_yet',
            dependency_on_a_node_that_is_not_there_yet,
            check_refuses('GRAPH_BUILDER_RAISED_ON_CHECK_INPUT'),
            StartQuarantined('WORKFLOW_CODE_RAISED', frozenset(), 'KeyError'),
        ),
        mutation(
            'dependency_named_twice',
            dependency_named_twice,
            check_refuses('GRAPH_JOIN_MEMBER_REPEATED'),
            refused_at_build('GRAPH_DUPLICATE_DEPENDENCY'),
        ),
        mutation(
            'end_join_member_named_twice',
            end_join_member_named_twice,
            check_refuses('GRAPH_JOIN_MEMBER_REPEATED'),
            refused_at_build('GRAPH_END_JOIN_MEMBER_REPEATED'),
        ),
        mutation(
            'output_that_has_no_value',
            output_that_has_no_value,
            check_refuses('OUTPUT_NODE_HAS_NO_VALUE'),
            refused_at_build('GRAPH_OUTPUT_NODE_HAS_NO_VALUE'),
        ),
        mutation(
            'join_node_with_no_member',
            join_node_with_no_member,
            check_refuses('GRAPH_JOIN_WITHOUT_MEMBERS'),
            refused_at_build('GRAPH_EMPTY_JOIN'),
        ),
        mutation(
            'end_join_with_no_member',
            end_join_with_no_member,
            check_refuses('GRAPH_JOIN_WITHOUT_MEMBERS'),
            refused_at_build('GRAPH_EMPTY_JOIN'),
        ),
        mutation(
            'node_of_a_task_that_the_version_does_not_list',
            node_of_a_task_that_the_version_does_not_list,
            Passes(frozenset({'WAIT_TARGET_NOT_NAMED'})),
            refused_at_build('NODE_DEFINITION_NOT_IN_DEFINITIONS'),
            frozenset({'gen_task_fanout'}),
        ),
        # The build is accepted; the engine then finds no registered queue for the node and quarantines the run.
        mutation(
            'node_on_a_queue_that_the_definitions_do_not_have',
            node_on_a_queue_that_the_definitions_do_not_have,
            check_refuses('NODE_QUEUE_NOT_IN_DEFINITIONS'),
            StartQuarantined('STEP_START_DEPLOYMENT_PROBLEM', frozenset(), 'QUEUE_NOT_REGISTERED'),
        ),
    )


GRAPH_MUTATIONS: Final[tuple[GraphMutation, ...]] = (
    *_structure_mutations(),
    *_binding_mutations(),
    *_timer_and_size_mutations(),
    *_builder_and_definition_mutations(),
)

# --- Valid graphs to mutate ----------------------------------------------------------------------------------------------


def generated_graphs(count: int) -> tuple[tuple[int, Graph], ...]:
    """The first `count` seeds (from 1) whose generated case has a graph as its root program that `perennial check` accepts,
    with that graph. Each graph is valid (`validate`), so a run of it starts; the check also refuses an `ended()` that has no
    effect (`has_an_ended_member_with_no_effect`). The seeds are the generator's, never invented here."""
    found: list[tuple[int, Graph]] = []
    seed = 0
    while len(found) < count:
        seed += 1
        assert seed < 10_000, f'fewer than {count} graph root cases in the first 10,000 seeds'
        program = generate(seed).program
        if isinstance(program, Graph) and not has_an_ended_member_with_no_effect(program):
            found.append((seed, program))
    return tuple(found)


def _join_of(node: Node) -> Join | None:
    return node.join if isinstance(node, JoinNode) else node.waits_for


def _members_that_every_way_needs(join: Join, needs_of_member: Callable[[Ref], frozenset[str]]) -> frozenset[str]:
    """The nodes that every way in which `join` holds needs, when a member needs `needs_of_member(member)`."""
    match join:
        case AllOf():
            enough = len(join.refs)
        case AnyOf():
            enough = 1
        case QuorumOf(k=k):
            enough = k
    counted = Counter(node for ref in join.refs for node in needs_of_member(ref))
    return frozenset(node for node, count in counted.items() if count > len(join.refs) - enough)


def has_an_ended_member_with_no_effect(graph: Graph) -> bool:
    """Whether a node waits for the end of a node that `completes_when` needs to complete, as the core finds it
    (`ENDED_NODE_REQUIRED_BY_END_JOIN`, `ended_members_without_effect`)."""
    needs: dict[str, frozenset[str]] = {}

    def needs_to_complete(ref: Ref) -> frozenset[str]:
        return frozenset() if ref.ended else needs[ref.node]

    # A node waits only for nodes before it, so the needs of each member are known.
    joins = {node.id: _join_of(node) for node in graph.nodes}
    for node_id, join in joins.items():
        before = frozenset[str]() if join is None else _members_that_every_way_needs(join, needs_to_complete)
        needs[node_id] = before | {node_id}
    needed_at_the_end = _members_that_every_way_needs(graph.end.completes_when, needs_to_complete)
    cannot_fail = {node.id for node in graph.nodes if isinstance(node, SleepNode) and node.waits_for is None}
    for node_id, join in joins.items():
        if join is None:
            continue
        ended_before_it = _members_that_every_way_needs(join, lambda ref: frozenset({ref.node}))
        plain = {ref.node for ref in join.refs if not ref.ended}
        for ref in join.refs:
            has_effect = ref.node not in ended_before_it or ref.node in needs[node_id] or ref.node in cannot_fail
            if ref.ended and ref.node not in plain and ref.node in needed_at_the_end and not has_effect:
                return True
    return False


# --- Meeting the engine -------------------------------------------------------------------------------------------------

MODE: Final = 'isolated'
"""The case mode of the palettes here: the defects do not depend on the seat kind (the check test runs all four modes)."""


def palette_checking(graph: Graph, other_targets_without: frozenset[str]) -> Palette:
    """The palette whose graph builds `graph` in `perennial check`."""
    return palette_with(MODE, (run_input(graph),), other_targets_without)


def palette_starting(other_targets_without: frozenset[str]) -> Palette:
    """The palette with the valid check inputs, for the start of a run of a mutated graph."""
    return palette_with(MODE, CHECK_INPUTS, other_targets_without)


@dataclass(frozen=True, slots=True)
class CheckRefused:
    """What `perennial.check` or `create` gave: a refusal with these codes."""

    codes: frozenset[str]


@dataclass(frozen=True, slots=True)
class CheckPanicked:
    """`perennial.check` raised a `PerennialDefect` that says the core panicked."""

    detail: str


@dataclass(frozen=True, slots=True)
class CheckPassed:
    """`perennial.check` accepted the program; `findings` are the codes of the findings it lists."""

    findings: frozenset[str]


CheckObserved = CheckRefused | CheckPanicked | CheckPassed


def observe_check(definitions: perennial.Definitions) -> CheckObserved:
    """Runs `perennial.check`. A `PerennialDefect` that says `the core panicked` is data (an open defect); any other
    exception is a defect of the test and rises."""
    try:
        checked = perennial.check(definitions)
    except perennial.PerennialDefect as defect:
        assert 'core panicked' in str(defect), f'a defect of another kind: {defect}'
        return CheckPanicked(str(defect))
    match checked:
        case perennial.Ok(value=passed):
            return CheckPassed(frozenset(finding.code.value for finding in passed.findings))
        case perennial.Err(error=perennial.InvalidConfig() as invalid):
            return CheckRefused(frozenset(problem.code.value for problem in invalid.problems))
    raise AssertionError(f'perennial.check gave {checked!r}')


BUILD_PROBLEM: Final = re.compile(r'^(?P<code>[A-Z_]+): ')


def problem_codes_of(detail: str) -> frozenset[str]:
    """The problem codes of the detail of a refused build (`the graph build has N problem(s); CODE: text; CODE: text`)."""
    parts = detail.split('; ')[1:]
    found = (BUILD_PROBLEM.match(part) for part in parts)
    return frozenset(match.group('code') for match in found if match is not None)


@dataclass(frozen=True, slots=True)
class StartedQuarantined:
    """The run started and the engine quarantined it: the quarantine reason and its detail text."""

    reason: str
    detail: str


@dataclass(frozen=True, slots=True)
class StartRefused:
    """The start call gave `NotStarted` with this deploy code."""

    deploy_code: str


@dataclass(frozen=True, slots=True)
class StartedNotQuarantined:
    """The run started and, when the engine had no more work, was not quarantined (it was open or ended)."""


StartObserved = StartedQuarantined | StartRefused | StartedNotQuarantined


class StartRuntime:
    """The test runtime that starts the runs of mutated graphs in the database at `url`, one run after the other.

    It holds one runtime at a time: the one of the palette that the last start asked for. A run that the engine quarantined
    has no more work, so it changes nothing for the next run. `created` counts the runtimes that it made."""

    def __init__(self, url: str) -> None:
        self._url = url
        self._open: tuple[frozenset[str], Palette, perennial.TestRuntime] | None = None
        self.created = 0

    async def of(self, other_targets_without: frozenset[str]) -> tuple[Palette, perennial.TestRuntime]:
        """The palette whose graph version does not list `other_targets_without`, and its runtime."""
        if self._open is not None and self._open[0] == other_targets_without:
            return self._open[1], self._open[2]
        await self.close()
        pal = palette_starting(other_targets_without)
        os.environ[ledger.DATABASE_URL_VARIABLE] = self._url
        created = await perennial.TestRuntime.create(pal.definitions, url=self._url)
        assert isinstance(created, perennial.Ok), f'the valid palette was refused: {created!r}'
        self._open = (other_targets_without, pal, created.value)
        self.created += 1
        return pal, created.value

    async def close(self) -> None:
        closing, self._open = self._open, None
        if closing is not None:
            await closing[2].close()


async def observe_start(graph: Graph, other_targets_without: frozenset[str], runtimes: StartRuntime) -> StartObserved:
    """Starts a run of `graph` on the valid palette and steps the engine until it has no more work. A start that is neither
    `Started` nor `NotStarted`, and a state that cannot be read, are defects of the test and rise."""
    pal, runtime = await runtimes.of(other_targets_without)
    started = await runtime.app.start(pal.workflows.graph, run_input(graph))
    match started:
        case perennial.NotStarted(reason=perennial.DeployError(code=code)):
            return StartRefused(code.value)
        case perennial.Started():
            await _step_until_idle(runtime)
            return await _state_of(runtime, started.run)
        case _:
            raise AssertionError(f'app.start gave {started!r}')


async def _step_until_idle(runtime: perennial.TestRuntime) -> None:
    for _ in range(IDLE_STEPS):
        stepped = await runtime.run_next()
        assert isinstance(stepped, perennial.Ok), f'test_runtime.step: {stepped!r}'
        if not stepped.value:
            return
    raise AssertionError(f'the engine did not go idle in {IDLE_STEPS} steps')


async def _state_of(
    runtime: perennial.TestRuntime, run: perennial.GraphRunRef[object, object]
) -> StartedQuarantined | StartedNotQuarantined:
    read = await runtime.app.state(run)
    assert isinstance(read, perennial.Found), f'app.state: {read!r}'
    state = read.value.state
    if isinstance(state, perennial.WorkflowRunQuarantined):
        return StartedQuarantined(state.quarantine.reason.value, state.quarantine.detail)
    return StartedNotQuarantined()


def check_mismatch(observed: CheckObserved, expected: CheckExpectation) -> str | None:
    """Why `observed` is not `expected`, or `None` when it is."""
    match expected:
        case Refuses(codes=codes):
            if isinstance(observed, CheckRefused) and observed.codes == codes:
                return None
            return f'expected the refusal {sorted(codes)}, observed {observed!r}'
        case Panics():
            if isinstance(observed, CheckPanicked):
                return None
            return f'expected the open defect (a panic of the core), observed {observed!r}'
        case Passes(findings=findings):
            if isinstance(observed, CheckPassed) and observed.findings == findings:
                return None
            return f'expected a pass with the findings {sorted(findings)}, observed {observed!r}'


def start_mismatch(observed: StartObserved, expected: StartExpectation) -> str | None:
    """Why `observed` is not `expected`, or `None` when it is."""
    match expected:
        case StartNotStarted(deploy_code=deploy_code):
            if isinstance(observed, StartRefused) and observed.deploy_code == deploy_code:
                return None
            return f'expected NotStarted {deploy_code}, observed {observed!r}'
        case StartQuarantined():
            return _quarantine_mismatch(observed, expected)


def _quarantine_mismatch(observed: StartObserved, expected: StartQuarantined) -> str | None:
    if not (isinstance(observed, StartedQuarantined) and observed.reason == expected.reason):
        return f'expected the quarantine {expected.reason}, observed {observed!r}'
    match expected.reason:
        case 'GRAPH_BUILD_REFUSED':
            if problem_codes_of(observed.detail) == expected.codes:
                return None
            return f'expected a refused build with {sorted(expected.codes)}, observed {observed!r}'
        case 'WORKFLOW_CODE_RAISED' | 'STEP_START_DEPLOYMENT_PROBLEM':
            if expected.detail_part in observed.detail:
                return None
            return f'expected the detail to hold `{expected.detail_part}`, observed {observed!r}'
