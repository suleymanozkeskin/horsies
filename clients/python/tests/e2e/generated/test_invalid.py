# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
# pyright: reportPrivateUsage=false
"""Tests of the invalid programs (package 9): each mutation gives exactly its refusal at the place the spec says (check, create
or start), a valid case gives none, and the completeness lists hold."""

from __future__ import annotations

import asyncio
import dataclasses
import re
from collections.abc import AsyncIterator, Iterator
from typing import Final, get_args

import perennial
import pytest
import pytest_asyncio
from perennial.core.client_checks import HOST_FINDING_CODES
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.generated.case import Graph, Mode
from tests.e2e.generated.check_inputs import CHECK_INPUTS
from tests.e2e.generated.invalid import (
    GRAPH_MUTATIONS,
    CheckObserved,
    CheckPanicked,
    CheckPassed,
    GraphMutation,
    Panics,
    Passes,
    Refuses,
    StartRuntime,
    StartedNotQuarantined,
    StartedQuarantined,
    StartQuarantined,
    check_mismatch,
    generated_graphs,
    observe_check,
    observe_start,
    palette_checking,
    problem_codes_of,
    start_mismatch,
)
from tests.e2e.generated.invalid_catalog import (
    NOT_MET_CHECK_CODES,
    NOT_MET_GRAPH_VARIANTS,
    VARIANTS_WITH_THE_CODE_OF_A_CAUSE,
    CODES_THE_CLIENT_DOES_NOT_LIST,
    LIVE_CHECK,
    all_check_codes,
    check_code_origins,
    check_codes_met,
    graph_problem_codes,
    graph_problem_variants,
    graph_variants_met,
)
from tests.e2e.generated.invalid_definitions import (
    DEFINITION_MUTATIONS,
    AcceptedAgainstSpec,
    DefinitionMutation,
    RefusedByException,
    with_extra,
)
from tests.e2e.generated.palette import palette, palette_with
from tests.e2e.scenarios import ledger

ALL_MODES: Final[tuple[Mode, ...]] = get_args(Mode)
CHECK_GRAPHS: Final = 3
"""Valid generated graphs that each mutation is applied to at check and create: a graph with one, several, a joined and a
child node are among the first seeds (the test lists the seeds)."""
START_GRAPHS: Final = 1
"""Graphs for the start of a run: each start is one more run to idle on the shared runtime (`StartRuntime`)."""

GRAPHS: Final = generated_graphs(CHECK_GRAPHS)
MUTATION_IDS: Final = [m.name for m in GRAPH_MUTATIONS]
DEFINITION_IDS: Final = [m.name for m in DEFINITION_MUTATIONS]


@pytest.fixture(scope='module')
def database_url() -> Iterator[str]:
    """One database of this test module (named with the prefix of the package). The ledger exists in it."""
    admin_url, name, url = create_temp_database()
    try:
        ledger.install(url)
        yield url
    finally:
        drop_temp_database(admin_url, name)


@pytest_asyncio.fixture(scope='module', loop_scope='module')
async def start_runtime() -> AsyncIterator[StartRuntime]:
    """The runtime of the start tests, in a database of its own: a runtime holds its database, and the tests of `create`
    make runtimes in the other one."""
    admin_url, name, url = create_temp_database()
    try:
        ledger.install(url)
        runtimes = StartRuntime(url)
        try:
            yield runtimes
        finally:
            await runtimes.close()
    finally:
        drop_temp_database(admin_url, name)


def _assert_check(observed: CheckObserved, expected: Refuses | Panics | Passes) -> None:
    mismatch = check_mismatch(observed, expected)
    assert mismatch is None, mismatch


# --- A valid case gives no refusal -----------------------------------------------------------------------------------------


@pytest.mark.parametrize('seed_and_graph', GRAPHS, ids=[f'seed_{seed}' for seed, _ in GRAPHS])
@pytest.mark.parametrize('mode', ALL_MODES)
def test_a_valid_generated_graph_gives_no_problem_and_no_finding_on_every_mode(
    seed_and_graph: tuple[int, Graph], mode: Mode
) -> None:
    from tests.e2e.generated.program_text import run_input

    _, graph = seed_and_graph
    observed = observe_check(palette_with(mode, (run_input(graph),), frozenset()).definitions)
    assert observed == CheckPassed(frozenset())


@pytest.mark.asyncio(loop_scope='module')
async def test_a_valid_generated_graph_starts_and_is_not_quarantined(start_runtime: StartRuntime) -> None:
    _, graph = GRAPHS[0]
    assert await observe_start(graph, frozenset(), start_runtime) == StartedNotQuarantined()


def test_the_valid_palette_gives_no_problem_and_the_check_inputs_are_the_ones_of_the_palette() -> None:
    assert observe_check(palette('isolated').definitions) == CheckPassed(frozenset())
    assert len(CHECK_INPUTS) == 3


# --- Graph mutations: check -------------------------------------------------------------------------------------------------


@pytest.mark.parametrize('mutation', GRAPH_MUTATIONS, ids=MUTATION_IDS)
@pytest.mark.parametrize('seed_and_graph', GRAPHS, ids=[f'seed_{seed}' for seed, _ in GRAPHS])
def test_a_mutated_graph_gives_exactly_its_check_refusal(mutation: GraphMutation, seed_and_graph: tuple[int, Graph]) -> None:
    _, graph = seed_and_graph
    observed = observe_check(palette_checking(mutation.apply(graph), mutation.other_targets_without).definitions)
    _assert_check(observed, mutation.check)


@pytest.mark.parametrize('mutation', GRAPH_MUTATIONS, ids=MUTATION_IDS)
@pytest.mark.asyncio
async def test_create_gives_the_refusal_of_check_for_a_mutated_graph(mutation: GraphMutation, database_url: str) -> None:
    """`TestRuntime.create` runs the same check: the same codes, or the same open defect, or a runtime."""
    _, graph = GRAPHS[0]
    definitions = palette_checking(mutation.apply(graph), mutation.other_targets_without).definitions
    await _assert_create(definitions, mutation.check, database_url)


async def _assert_create(definitions: perennial.Definitions, expected: Refuses | Panics | Passes, url: str) -> None:
    match expected:
        case Refuses(codes=codes):
            created = await perennial.TestRuntime.create(definitions, url=url)
            assert isinstance(created, perennial.Err), created
            assert isinstance(created.error, perennial.InvalidConfig), created
            # A finding (a thing that the check could not verify) lists in `check` and never refuses `create`.
            refusing = codes - HOST_FINDING_CODES
            assert frozenset(problem.code.value for problem in created.error.problems) == refusing
        case Panics():
            with pytest.raises(perennial.PerennialDefect, match='core panicked'):
                await perennial.TestRuntime.create(definitions, url=url)
        case Passes():
            created = await perennial.TestRuntime.create(definitions, url=url)
            assert isinstance(created, perennial.Ok), created
            await created.value.close()


# --- Graph mutations: start -------------------------------------------------------------------------------------------------


@pytest.mark.parametrize('mutation', GRAPH_MUTATIONS, ids=MUTATION_IDS)
@pytest.mark.asyncio(loop_scope='module')
async def test_a_run_of_a_mutated_graph_gives_exactly_its_start_refusal(
    mutation: GraphMutation, start_runtime: StartRuntime
) -> None:
    for _, graph in GRAPHS[:START_GRAPHS]:
        observed = await observe_start(mutation.apply(graph), mutation.other_targets_without, start_runtime)
        mismatch = start_mismatch(observed, mutation.start)
        assert mismatch is None, mismatch


@pytest.mark.asyncio(loop_scope='module')
async def test_starts_on_one_palette_share_one_runtime_and_one_run_leaves_nothing_for_the_next(start_runtime: StartRuntime) -> None:
    """A refused start costs no runtime of its own, and a valid graph after a refused one still starts."""
    _, graph = GRAPHS[0]
    refused = next(m for m in GRAPH_MUTATIONS if m.name == 'quorum_of_zero')
    assert refused.other_targets_without == frozenset()
    await start_runtime.of(frozenset())
    before = start_runtime.created
    for _ in range(2):
        assert start_mismatch(await observe_start(refused.apply(graph), frozenset(), start_runtime), refused.start) is None
        assert await observe_start(graph, frozenset(), start_runtime) == StartedNotQuarantined()
    assert start_runtime.created == before


def test_the_codes_of_a_refused_build_are_read_from_the_detail_text() -> None:
    detail = 'the graph build has 3 problem(s); GRAPH_EMPTY_JOIN: EmptyJoin { context: "x" }; SINK_NODE_NOT_IN_END_JOIN: S { a: 1 }; and 1 more'
    assert problem_codes_of(detail) == frozenset({'GRAPH_EMPTY_JOIN', 'SINK_NODE_NOT_IN_END_JOIN'})


# --- Definition mutations -------------------------------------------------------------------------------------------------


def _checked(mutation: DefinitionMutation) -> CheckObserved:
    return observe_check(with_extra(palette('isolated'), mutation.build()))


@pytest.mark.parametrize('mutation', DEFINITION_MUTATIONS, ids=DEFINITION_IDS)
def test_a_defective_definition_gives_exactly_its_check_refusal(mutation: DefinitionMutation) -> None:
    match mutation.expected:
        case Refuses() | Panics() | Passes():
            _assert_check(_checked(mutation), mutation.expected)
        case RefusedByException(error_type=error_type, message_part=message_part):
            with pytest.raises(error_type, match=re.escape(message_part)):
                _checked(mutation)
        case AcceptedAgainstSpec():
            assert isinstance(_checked(mutation), CheckPassed), 'the engine accepted the definition (an open defect)'


@pytest.mark.parametrize(
    'mutation',
    [m for m in DEFINITION_MUTATIONS if isinstance(m.expected, AcceptedAgainstSpec)],
    ids=lambda m: m.name,
)
@pytest.mark.xfail(strict=True, reason='an entry that the spec refuses and the engine accepts is a known finding; no mutation is of that kind now (the engine refuses a retry `max_attempts` outside 2..=32,767), so this test has no case')
def test_the_spec_refuses_a_definition_that_the_engine_accepts(mutation: DefinitionMutation) -> None:
    assert isinstance(mutation.expected, AcceptedAgainstSpec)
    _assert_check(_checked(mutation), Refuses(mutation.expected.codes))


TWO_FORMS_MUTATION: Final = 'workflow_listed_under_two_forms'
"""The mutation whose `TestRuntime.create` once never answered (a panic in a callback); its test waits with a bound."""
CREATE_ANSWER_BOUND_SECONDS: Final = 20.0
"""Engine tuning: the longest wait for that `create`; a create that answers returns in well under one second, so the bound
only turns a hang into a failure and decides no outcome."""


@pytest.mark.parametrize(
    'mutation',
    [
        m
        for m in DEFINITION_MUTATIONS
        if isinstance(m.expected, (Refuses, Panics, Passes))
    ],
    ids=lambda m: m.name,
)
@pytest.mark.asyncio
async def test_create_gives_the_refusal_of_check_for_a_defective_definition(
    mutation: DefinitionMutation, database_url: str
) -> None:
    assert isinstance(mutation.expected, (Refuses, Panics, Passes))
    definitions = with_extra(palette('isolated'), mutation.build())
    await _assert_create(definitions, mutation.expected, database_url)


@pytest.mark.asyncio
async def test_create_answers_for_a_workflow_name_listed_under_two_forms(database_url: str) -> None:
    mutation = next(m for m in DEFINITION_MUTATIONS if m.name == TWO_FORMS_MUTATION)
    assert isinstance(mutation.expected, Refuses)
    definitions = with_extra(palette('isolated'), mutation.build())
    created = await asyncio.wait_for(perennial.TestRuntime.create(definitions, url=database_url), CREATE_ANSWER_BOUND_SECONDS)
    assert isinstance(created, perennial.Err) and isinstance(created.error, perennial.InvalidConfig), created


# --- The proof: a mutation whose code is changed fails its test --------------------------------------------------------------


def test_a_changed_code_fails_the_comparison_of_a_graph_mutation() -> None:
    _, graph = GRAPHS[0]
    mutation = next(m for m in GRAPH_MUTATIONS if m.name == 'quorum_of_zero')
    observed = observe_check(palette_checking(mutation.apply(graph), mutation.other_targets_without).definitions)
    assert check_mismatch(observed, mutation.check) is None
    assert isinstance(mutation.check, Refuses)
    wrong = dataclasses.replace(mutation.check, codes=frozenset({'QUORUM_ABOVE_DEPENDENCY_COUNT'}))
    assert check_mismatch(observed, wrong) is not None
    assert check_mismatch(CheckPassed(frozenset()), mutation.check) is not None
    assert check_mismatch(CheckPanicked('core panicked'), mutation.check) is not None


def test_a_changed_start_code_fails_the_comparison() -> None:
    mutation = next(m for m in GRAPH_MUTATIONS if m.name == 'quorum_of_zero')
    assert isinstance(mutation.start, StartQuarantined)
    detail = f'the graph build has 1 problem(s); {next(iter(mutation.start.codes))}: x'
    observed = StartedQuarantined('GRAPH_BUILD_REFUSED', detail)
    assert start_mismatch(observed, mutation.start) is None
    wrong = dataclasses.replace(mutation.start, codes=frozenset({'GRAPH_EMPTY_JOIN'}))
    assert start_mismatch(observed, wrong) is not None


def test_a_changed_code_fails_the_test_of_a_definition_mutation() -> None:
    mutation = next(m for m in DEFINITION_MUTATIONS if m.name == 'retry_names_no_code')
    assert isinstance(mutation.expected, Refuses)
    observed = _checked(mutation)
    assert check_mismatch(observed, mutation.expected) is None
    wrong = dataclasses.replace(mutation.expected, codes=frozenset({'RETRY_CODE_NAMED_TWICE'}))
    assert check_mismatch(observed, wrong) is not None


# --- Completeness ----------------------------------------------------------------------------------------------------------


def test_every_graph_validation_variant_is_met_by_a_mutation_or_listed_with_a_reason() -> None:
    variants = frozenset(graph_problem_variants())
    met = graph_variants_met()
    listed = frozenset(NOT_MET_GRAPH_VARIANTS)
    assert met & listed == frozenset(), f'met and listed: {sorted(met & listed)}'
    assert variants - met - listed == frozenset(), f'neither met nor listed: {sorted(variants - met - listed)}'
    assert listed - variants == frozenset(), f'listed but not a variant: {sorted(listed - variants)}'
    assert all(reason for reason in NOT_MET_GRAPH_VARIANTS.values())


def test_every_variant_has_a_start_code_in_the_source() -> None:
    assert set(graph_problem_codes()) | VARIANTS_WITH_THE_CODE_OF_A_CAUSE == set(graph_problem_variants())


def test_every_check_problem_code_is_met_by_a_mutation_or_listed_with_a_reason() -> None:
    codes = all_check_codes()
    origins = check_code_origins()
    met = check_codes_met()
    live = frozenset(code for code in codes if origins[code] == 'Live')
    listed = frozenset(NOT_MET_CHECK_CODES)
    assert set(origins) - codes == set(CODES_THE_CLIENT_DOES_NOT_LIST), 'the codes of the core that the Python enum lacks'
    assert codes <= set(origins), f'a code with no origin: {sorted(codes - set(origins))}'
    assert met & listed == frozenset(), f'met and listed: {sorted(met & listed)}'
    assert met & live == frozenset(), f'a live check code met by a static mutation: {sorted(met & live)}'
    assert codes - met - live - listed == frozenset(), f'neither met nor listed: {sorted(codes - met - live - listed)}'
    assert listed - codes == frozenset(), f'listed but no code: {sorted(listed - codes)}'
    assert all(NOT_MET_CHECK_CODES.values())
    assert LIVE_CHECK


def test_a_met_code_is_one_that_some_mutation_expects_at_a_place_that_can_give_it() -> None:
    codes = all_check_codes()
    assert check_codes_met() <= codes, sorted(check_codes_met() - codes)


def test_every_mutation_name_is_unique() -> None:
    names = [m.name for m in GRAPH_MUTATIONS] + [m.name for m in DEFINITION_MUTATIONS]
    assert len(names) == len(set(names))
