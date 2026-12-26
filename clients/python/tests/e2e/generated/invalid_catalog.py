"""The completeness list of the invalid programs: which refusals the mutations meet, and why the others are not met.

The lists of refusals are READ FROM THE CODE, never typed here:

- `GraphValidationProblem` and its `code()` text: `core/src/workflow_engine/graph_runtime.rs`.
- `CheckProblemCode` (all codes): the Python enum `horsies.CheckProblemCode`; the origin of each code (core static rules,
  a client check, or the live check): `core/src/check/origin.rs`.

What this file holds by hand is the reason for each refusal that no mutation meets (`NOT_MET_GRAPH_VARIANTS`,
`NOT_MET_CHECK_CODES`). `unmet_*` and the test of `test_invalid.py` make each refusal either met or listed, never both,
never neither.
"""

from __future__ import annotations

import pathlib
import re
from typing import Final

import horsies
from tests.e2e.generated.invalid import GRAPH_MUTATIONS, Passes, Refuses, StartQuarantined
from tests.e2e.generated.invalid_definitions import DEFINITION_MUTATIONS, AcceptedAgainstSpec

REPOSITORY: Final = pathlib.Path(__file__).resolve().parents[5]
GRAPH_RUNTIME: Final = REPOSITORY / 'core/src/workflow_engine/graph_runtime.rs'
CHECK_ORIGIN: Final = REPOSITORY / 'core/src/check/origin.rs'

VARIANT_LINE: Final = re.compile(r'^    ([A-Z][A-Za-z]+)(?: \{|,)', re.MULTILINE)
CODE_ARM: Final = re.compile(r'Self::([A-Z][A-Za-z]+)(?: \{ \.\. \})? =>\s*\{?\s*"([A-Z_]+)"', re.MULTILINE)
ORIGIN_ARM: Final = re.compile(r'CheckProblemCode::([A-Za-z0-9]+) => CheckOrigin::([A-Za-z]+)')
CAMEL_WORD: Final = re.compile(r'(?<!^)(?=[A-Z])')


def graph_problem_variants() -> tuple[str, ...]:
    """The variants of `GraphValidationProblem`, in the order of the source."""
    source = GRAPH_RUNTIME.read_text()
    body = source.split('pub enum GraphValidationProblem {', 1)[1].split('\n}\n', 1)[0]
    depth_zero = re.sub(r'\{[^{}]*\}', '{ }', body)
    return tuple(VARIANT_LINE.findall(depth_zero))


def graph_problem_codes() -> dict[str, str]:
    """The start code of each variant (`GraphValidationProblem::code()`)."""
    source = GRAPH_RUNTIME.read_text()
    arms = source.split("pub const fn code(&self) -> &'static str {", 1)[1].split('\n    }\n', 1)[0]
    return {variant: code for variant, code in CODE_ARM.findall(arms)}


VARIANTS_WITH_THE_CODE_OF_A_CAUSE: Final = frozenset({'SignalWaitMatchKeyRefused'})
"""The variants whose start code is the one of the cause that they hold, so `code()` names none for them."""


def check_code_origins() -> dict[str, str]:
    """The origin (`CoreStatic`, `Client`, `Live`) of each check problem code, by the text of the code."""
    found = ORIGIN_ARM.findall(CHECK_ORIGIN.read_text())
    return {CAMEL_WORD.sub('_', variant).upper(): origin for variant, origin in found}


def all_check_codes() -> frozenset[str]:
    return frozenset(code.value for code in horsies.CheckProblemCode)


def check_codes_met() -> frozenset[str]:
    """The check codes that some mutation expects: a refusal of `check` and `create`, a finding, or an accepted-against-spec value."""
    met: set[str] = set()
    for graph in GRAPH_MUTATIONS:
        if isinstance(graph.check, Refuses):
            met |= graph.check.codes
        if isinstance(graph.check, Passes):
            met |= graph.check.findings
        if isinstance(graph.start, StartQuarantined) and graph.start.codes == frozenset({'NODE_DEFINITION_NOT_IN_DEFINITIONS'}):
            met |= graph.start.codes
    for definition in DEFINITION_MUTATIONS:
        if isinstance(definition.expected, Refuses | AcceptedAgainstSpec):
            met |= definition.expected.codes
        if isinstance(definition.expected, Passes):
            met |= definition.expected.findings
    return frozenset(met)


def graph_variants_met() -> frozenset[str]:
    """The variants whose start code some mutation expects in the detail of a refused build."""
    start_codes = {code for m in GRAPH_MUTATIONS if isinstance(m.start, StartQuarantined) for code in m.start.codes}
    return frozenset(variant for variant, code in graph_problem_codes().items() if code in start_codes)


# --- Why a refusal is not met --------------------------------------------------------------------------------------------

BUILDER_NEVER_MAKES: Final = 'the builder of the palette graph cannot make it: '
GRAMMAR_HAS_NONE: Final = 'the case grammar has no production that makes it: '
PALETTE_PICKS_THE_SIGNAL: Final = 'the palette takes the signal class by the match key of the case: a wait with a key names the signal that requires one, a wait without a key the one that takes none (`tests/integration/test_signal_match_key_rule.py` has the refusals)'

NOT_MET_GRAPH_VARIANTS: Final[dict[str, str]] = {
    'CheckInputsEmpty': 'the check input list is the one input of the mutated graph; a palette with no check input is a palette, not a generated program',
    'GraphEmpty': BUILDER_NEVER_MAKES + '`g.end` needs an output node, so a graph with no node cannot be ended; the interpreter raises (see `dependency_on_a_node_that_is_not_there_yet`)',
    'InvalidStepSeq': BUILDER_NEVER_MAKES + 'the native builder numbers the nodes itself',
    'DependencyNotFound': BUILDER_NEVER_MAKES + 'a dependency is a node object of the builder; the case text names an earlier node, and a name that is not there makes the interpreter raise. Only a node of another builder run gives it, and the Python builder refuses such a node first (`NODE_OF_ANOTHER_BUILDER`, `graph_waits_for_a_node_of_another_builder`)',
    'BindingSourceNotFound': BUILDER_NEVER_MAKES + 'only a node of another builder run gives it, and the Python builder refuses such a node first (`NODE_OF_ANOTHER_BUILDER`)',
    'OutputNodeNotFound': BUILDER_NEVER_MAKES + 'only a node of another builder run gives it, and the Python builder refuses such a node first (`NODE_OF_ANOTHER_BUILDER`)',
    'EndJoinMemberNotFound': BUILDER_NEVER_MAKES + 'only a node of another builder run gives it, and the Python builder refuses such a node first (`NODE_OF_ANOTHER_BUILDER`)',
    'GraphCycleDetected': BUILDER_NEVER_MAKES + 'a node waits only for nodes that exist, so the dependencies point to earlier nodes',
    'InvalidEndHooks': GRAMMAR_HAS_NONE + 'end hooks on nodes (a node of the grammar has no hook list)',
    'DuplicateInputField': BUILDER_NEVER_MAKES + 'the node input of the palette has one `values` and one `outcomes` field, each bound once',
    'InvalidPriority': BUILDER_NEVER_MAKES + 'the Python graph builder gives no priority to a node',
    'InvalidDeadline': GRAMMAR_HAS_NONE + 'a deadline on a task node or a child node',
    'SignalWaitEndRequestForbidden': GRAMMAR_HAS_NONE + 'the signal `horsies.end_request` (the signal names of the grammar are `GenNote`, `GenTight`, `GenAsk`)',
    'SignalWaitNameEmpty': BUILDER_NEVER_MAKES + 'a signal wait takes a signal class, and the class decorator refuses an empty name',
    'SignalWaitMatchKeyRefused': PALETTE_PICKS_THE_SIGNAL,
    'NodeDefinitionNotInCandidates': GRAMMAR_HAS_NONE + 'a node call with `among` (each task call of the palette names its task)',
    'RunLimitFieldIsNodeReference': GRAMMAR_HAS_NONE + 'a task keyed by an input field (the palette has no field-keyed run limit)',
    'InvalidStaticInput': BUILDER_NEVER_MAKES + 'the client encodes every static input itself',
    'BuilderRaised': 'met by `dependency_on_a_node_that_is_not_there_yet` through the client code `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT` and the quarantine `WORKFLOW_CODE_RAISED`; the core variant is made by a builder of the core, none exists',
    'BuilderDataRefused': 'a blueprint text above 64 MiB (`GraphTooLarge`) needs a graph of that size, and `NODE_INPUT_TOO_LARGE` or `GRAPH_TOO_MANY_NODES` is given first; a refused field is a client binding defect',
    'JoinTreeTooDeep': GRAMMAR_HAS_NONE + 'a join inside a join (the joins of the grammar are flat lists of nodes)',
    'JoinTreeTooLarge': GRAMMAR_HAS_NONE + 'a join of 16,384 items: a join names each node once, and a graph holds at most 10,000 nodes',
}

LIVE_CHECK: Final = 'live check: it needs a database and `ops.check_live`; `horsies.check` and `create` never run it'
CONFIG: Final = 'a worker, database or cluster configuration problem: `horsies.check(definitions)` takes no configuration, and the palette runs on the test runtime'
NOT_BUILT: Final = 'not built in this package: needs a hand-written definition or body that the three client forms of the palette do not hold (listed in the report)'
PYTHON_CANNOT: Final = 'the Python client cannot make it: '

RUST_ONLY: Final = 'a code of the Rust client only: it is in the core list and not in the Python enum'
NOT_MET_CHECK_CODES: Final[dict[str, str]] = {
    **{
        code: CONFIG
        for code in (
            'CLUSTER_CAP_WITH_PREFETCH',
            'DATABASE_URL_MALFORMED',
            'POOLER_SESSION_URL_EQUALS_DATABASE_URL',
            'SELF_STOP_NOT_ABOVE_BEAT_INTERVAL',
            'WAKE_UP_SLICE_AND_LINGER_NOT_BELOW_TIME_LIMIT',
            'WORKER_HAS_NO_CHILD_PROCESSES',
            'WORKER_HAS_NO_SEAT_FOR_TASK_MODE',
            'WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS',
            'WORKER_HAS_NO_SCHEDULER',
            'WORKER_SERVES_NO_QUEUE',
            'WORKFLOW_POLICY_MISSING',
            'QUEUE_NAME_REPEATED',
            'INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT',
            'APP_DATABASE_NAME_REPEATED',
            'NAME_TEXT_INVALID',
            'DURATION_NOT_WHOLE_DAYS',
        )
    },
    'CONFIG_KEY_UNKNOWN': PYTHON_CANNOT + 'a code of the TypeScript client; an unknown argument of the Python configuration is a `TypeError`',
    'DEFINITION_LIST_ABOVE_MAXIMUM': NOT_BUILT + '; a workflow that lists more step definitions than the list maximum',
    'END_HOOK_CYCLE': PYTHON_CANNOT + 'a task takes no end hooks (`task()` has no `end_hooks` argument), and hook targets are tasks, so no hook chain can close',
    'ERROR_CODE_REPEATED': NOT_BUILT + '; two declared error classes of one definition with one code (the Python client gives the code since it sends each class)',
    'GRAPH_JOIN_TREE_TOO_DEEP': GRAMMAR_HAS_NONE + 'a join inside a join',
    'GRAPH_JOIN_TREE_TOO_LARGE': GRAMMAR_HAS_NONE + 'a join of 16,384 items (a graph has at most 10,000 nodes and a join names each once)',
    'GRAPH_SIGNAL_WAIT_OF_END_REQUEST': GRAMMAR_HAS_NONE + 'the signal `horsies.end_request`',
    'GRAPH_TOO_LARGE': 'a blueprint text above 64 MiB; `NODE_INPUT_TOO_LARGE` and `GRAPH_TOO_MANY_NODES` are given first by every graph the grammar can make that large',
    'RUN_LIMIT_KEY_IS_NODE_REFERENCE': GRAMMAR_HAS_NONE + 'a graph task keyed by an input field (the palette has no field-keyed limit)',
    'RUN_LIMIT_WAIT_CYCLE': NOT_BUILT + '; limits that wait for each other through runs',
    'SCHEDULE_LIMIT_KEY_INVALID': GRAMMAR_HAS_NONE + 'a schedule of a task keyed by an input field (the palette has no field-keyed run limit)',
    'SCHEDULE_INPUT_TOO_LARGE': NOT_BUILT + '; a schedule input above the stored value limit',
    'NODE_QUEUE_NOT_IN_DEFINITIONS': GRAMMAR_HAS_NONE + 'a node call that names a queue',
    'APP_IMPORT_RAISED': 'raised by `horsies check <locator>` when the import of the app module raises; it needs a module file, not a definitions object',
    'BODY_SCAN_BOUND_REACHED': NOT_BUILT + '; a body above the scan bounds of the client',
    'CHILD_NESTING_CANNOT_END': NOT_BUILT + '; a chain of graph child nodes that names itself without a `waits_for` (the palette builds finite graphs)',
    'DURABLE_BODY_READS_FILE': NOT_BUILT + '; `open()` or `Path.read_text()` in a durable body (the Python client gives the code)',
    **{
        code: NOT_BUILT + '; a schedule pattern that the core cannot read (the palette schedules are daily patterns in UTC)'
        for code in ('CRON_EXPRESSION_MALFORMED', 'DURATION_NOT_WHOLE_SECONDS', 'TIME_ZONE_UNKNOWN')
    },
    'ON_STOP_REQUEST_ON_SHARED_TASK': NOT_BUILT + '; a shared task that names `on_stop_request` (the types refuse it, the core gives the code)',
    'NEW_SEGMENT_OF_ANOTHER_WORKFLOW': GRAMMAR_HAS_NONE + '`new_segment` (a later grammar extension adds it)',
    'RECORD_FUNCTION_CALLS_HORSIES': GRAMMAR_HAS_NONE + 'a recorded value (`record`; a later grammar extension adds it)',
    'RECORD_FUNCTION_DOES_IO': GRAMMAR_HAS_NONE + 'a recorded value (`record`; a later grammar extension adds it)',
    'RUN_LIMIT_KEY_OF_ANOTHER_INPUT': NOT_BUILT + '; a run limit keyed by a field that the input does not have',
    **{
        code: NOT_BUILT + '; the members of `wait_first` (the palette bodies wait with `wait_first_list`, whose members have no name)'
        for code in ('WAIT_MEMBER_NAME_REPEATED', 'WAIT_MEMBER_NAME_NOT_LITERAL', 'WAIT_MEMBER_NAME_EMPTY', 'WAIT_MEMBER_NAME_NOT_IDENTIFIER', 'WAIT_MEMBER_COUNT_ABOVE_MAXIMUM', 'WAIT_MEMBER_LIST_NOT_LITERAL')
    },
    'RUN_LIMIT_KEY_FIELD_NOT_TEXT_OR_INTEGER': NOT_BUILT + '; a run limit keyed by an optional field, or by a field that is no text and no integer',
    'NODE_INPUT_TYPE_MISMATCH': NOT_BUILT + '; a graph node with a static input of another type than the input type of its task or workflow (the palette graph builds node inputs from the generated work)',
    'RECORD_UNION_MEMBERS_OVERLAP': NOT_BUILT + '; a union of two records of one shape in a declared type (the palette types hold no record union)',
    'UNION_MEMBERS_SHARE_JSON_FORM': NOT_BUILT + '; a union of two value types with one JSON form (the palette types hold no such union)',
    'TEXT_NOT_UTF8': NOT_BUILT + '; a definition text with a lone surrogate (the palette names are ASCII)',
}
CODES_THE_CLIENT_DOES_NOT_LIST: Final[dict[str, str]] = {
    'WORKFLOW_NAME_REPEATED': PYTHON_CANNOT + 'the client merges the versions of one name into one declaration; a name under two forms gives `WORKFLOW_FORM_MISMATCH`',
    'RUN_LIMIT_SCOPE_INVALID': PYTHON_CANNOT + 'each binding sends its own declaration (the scope and key field that `per_key` or `per_creating_run` gives), so a binding fits its declaration; one limit bound in two scopes is two declarations of one name (`RUN_LIMIT_NAME_REPEATED`, met by `one_limit_with_two_scopes`)',
    'DEFINITION_NOT_LISTED': PYTHON_CANNOT + 'the client lists every object it reads, and an object that is not listed gives `DEFINITION_REFERENCED_NOT_LISTED` or `STEP_CALL_NOT_IN_DEFINITIONS`',
    'IMPLEMENTATION_NOT_LISTED': PYTHON_CANNOT + 'the client registers the body of every workflow version it declares; a workflow name under two forms is one `WORKFLOW_FORM_MISMATCH` (`workflow_listed_under_two_forms`)',
    'RETRY_WAIT_COUNT_MISMATCH': PYTHON_CANNOT + '`Retry.fixed` takes one `delay`, so no Python retry policy lists another count of waits',
    'OBSERVED_RUN_NOT_IN_DEFINITIONS': PYTHON_CANNOT + 'the client scan does not name the read of another run',
    'DURATION_NOT_WHOLE_MICROSECONDS': PYTHON_CANNOT + 'a `timedelta` is a whole number of microseconds',
    'EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT': PYTHON_CANNOT + 'the Python client supports every execution mode',
    'EXECUTION_MODE_BODY_KIND_MISMATCH': PYTHON_CANNOT + 'the client derives the seat kind from the body form (a `def` body on shared seats is a thread seat), so the execution word and the body cannot disagree',
    'BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND': RUST_ONLY,
    'CONFIG_KEY_UNKNOWN': 'a code of the TypeScript client only: a Python or Rust configuration refuses an unknown name by the language',
    'PANIC_STRATEGY_IS_ABORT': RUST_ONLY,
    'SCHEDULE_OPTION_NOT_FOR_TARGET': RUST_ONLY,
}


def unmet_check_codes() -> frozenset[str]:
    """The codes of the catalog that no mutation expects."""
    return all_check_codes() - check_codes_met()


def unmet_graph_variants() -> frozenset[str]:
    return frozenset(graph_problem_variants()) - graph_variants_met()
