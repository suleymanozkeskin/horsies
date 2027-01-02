# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
# pyright: reportUnknownParameterType=false, reportMissingParameterType=false, reportUnusedFunction=false
"""The durable and graph interpreters of the palette (design 1.2, 2.2). THIS FILE IS THE SOURCE of `workflows_blocking.py`.

`build_workflows` makes the definitions `gen_durable` (versions 1 and 2) and `gen_graph` for one mode plan. The program is
data: each run gets the canonical text of its subtree and interprets it. Every call of a palette definition is an explicit
`match` arm on its name, so the body scan of `perennial check` finds each call; `tasks.<name>` and the workflow names
resolve through the closure.

The durable body returns `RunSummary(path, entries)`: one entry per statement that records what the body saw, in the
JSON forms of the model (`views`). `StopSteps` records no views: the call gives none; the observer reads them from the
ended steps.

`make_blocking.py` turns this file into the `def` form for thread seats; edit this file, never the generated one.
"""

from __future__ import annotations

from typing import Any, cast

import perennial

import perennial.sets
from tests.e2e.generated.case import (
    AllOf,
    AnyOf,
    ArrivalMember,
    BodyRaises,
    ChildNode,
    Durable,
    Graph,
    Join,
    JoinNode,
    Node,
    NodeQueue,
    OnFail,
    OnFailContinue,
    OnFailReturnErr,
    NewSegment,
    OnFailReturnOutcome,
    PendingMember,
    QuorumOf,
    ReadKindName,
    ReturnErr,
    ReturnOk,
    RunChild,
    RunStep,
    SignalWaitNode,
    Publish,
    Read,
    Record,
    Send,
    SendKey,
    Sleep,
    SleepNode,
    StartChild,
    StartRun,
    StartStep,
    StartStepList,
    StepKindName,
    StopSteps,
    TaskNode,
    ValueOf,
    WaitAll,
    WaitAllList,
    WaitFirst,
    Work,
)
from tests.e2e.generated.bounds import KEY_KEEP_LONG_UNITS
from tests.e2e.generated.check_inputs import CHECK_INPUTS
from tests.e2e.generated.palette_plan import Placement
from tests.e2e.generated.palette_types import (
    GEN_PATCH,
    GEN_PUBLISHED,
    BoundSpec,
    GenAsk,
    GenError,
    GenNote,
    GenPublished,
    GenTight,
    KeyedGenAsk,
    KeyedGenNote,
    KeyedGenTight,
    NodeValue,
    RunIn,
    RunSummary,
    WorkIn,
    WorkOut,
)
from tests.e2e.generated.program_text import (
    entry_text,
    parse_durable,
    parse_graph,
    run_input,
    script_step,
    units,
    work_input,
)
from tests.e2e.generated.interpreter_support import (
    FunctionBehindAnObject,
    JsonEntry,
    ReadLog,
    BodyRaised,
    ReadRecord,
    RunState,
    SendLog,
    SendRecord,
    StartLog,
    StartRecord,
    WorkflowSet,
    payload_text,
    trail_of,
)
from tests.e2e.generated.tasks import TaskSet
from tests.e2e.generated.views import view_of_outcome

type StepResult = perennial.sets.StepOutcome[WorkOut, GenError]
type PendingStep = perennial.Pending[StepResult]
type TaskRef = perennial.TaskRunRef[WorkIn, WorkOut, GenError]
type SendResult = perennial.sets.RecordedSendOutcome[TaskRef] | perennial.sets.RecordedKeyedSendOutcome[TaskRef]
type StartResult = (
    perennial.sets.RecordedStartOutcome[perennial.DurableRunRef[RunIn, RunSummary, GenError]]
    | perennial.sets.RecordedKeyedStartOutcome[perennial.DurableRunRef[RunIn, RunSummary, GenError]]
    | perennial.sets.RecordedStartOutcome[perennial.GraphRunRef[RunIn, NodeValue]]
    | perennial.sets.RecordedKeyedStartOutcome[perennial.GraphRunRef[RunIn, NodeValue]]
)
type ChildResult = perennial.sets.ChildOutcome[RunSummary, GenError] | perennial.sets.GraphChildOutcome[NodeValue]
type PendingChild = (
    perennial.Pending[perennial.sets.ChildOutcome[RunSummary, GenError]]
    | perennial.Pending[perennial.sets.GraphChildOutcome[NodeValue]]
)
type StatementEnd = perennial.Err[GenError] | StepResult | ChildResult | None
type DurableEnd = StatementEnd | perennial.Ok[RunSummary] | perennial.NewSegment

QUEUE_NOT_IN_DEFINITIONS = perennial.Queue('gen_queue_not_in_definitions', priority=50)
"""A queue that no task and no workflow of the palette names. Only an invalid graph puts a node on it. A node call sends
the name alone, so the priority (that of `Queue.DEFAULT`) decides nothing."""

def build_workflows(
    tasks: TaskSet,
    durable: Placement,
    graph: Placement,
    inline_allowed: bool,
    read_log: ReadLog,
    send_log: SendLog,
    start_log: StartLog,
    check_inputs: tuple[RunIn, *tuple[RunIn, ...]] = CHECK_INPUTS,
    graph_other_targets_without: frozenset[str] = frozenset(),
) -> WorkflowSet:
    """The durable and graph definitions, calling `tasks`. Each read of a body adds a record to `read_log`, each send that
    made or named a task run adds one to `send_log`, each start of a run adds one to `start_log`. `inline_allowed`: every
    task of the inline arms runs in the seat kind of the wake-up (the check refuses an inline step of any other kind); a
    plan that does not allow it has no inline arms. `check_inputs`: the inputs that `perennial check` builds the graph from.
    `graph_other_targets_without`: palette task names that the graph does not list in `other_targets` (the invalid-program
    mutations use both; a valid palette uses the defaults)."""

    def hooks_of(work: Work) -> tuple[perennial.EndHook, ...]:
        return (perennial.EndHook.task(tasks.gen_hook_task),) if work.hook else ()

    async def step_call(ctx: perennial.AsyncWorkflowContext, kind: StepKindName, work: Work) -> StepResult:
        step_in = work_input(work, kind)
        match kind:
            case 'queued':
                return await queued_call(ctx, work, step_in)
            case 'inline':
                return await inline_call(ctx, work, step_in)
            case 'database':
                return await database_call(ctx, work, step_in)

    async def queued_call(ctx: perennial.AsyncWorkflowContext, work: Work, step_in: WorkIn) -> StepResult:
        match work.palette_task:
            case 'gen_task_none':
                return await ctx.run_step(tasks.gen_task_none, step_in, end_hooks=hooks_of(work))
            case 'gen_task_declared':
                return await ctx.run_step(tasks.gen_task_declared, step_in, end_hooks=hooks_of(work))
            case 'gen_task_loss':
                return await ctx.run_step(tasks.gen_task_loss, step_in, end_hooks=hooks_of(work))
            case 'gen_task_exponential':
                return await ctx.run_step(tasks.gen_task_exponential, step_in, end_hooks=hooks_of(work))
            case 'gen_task_slow':
                return await ctx.run_step(tasks.gen_task_slow, step_in, end_hooks=hooks_of(work))
            case 'gen_task_fanout':
                return await ctx.run_step(tasks.gen_task_fanout, step_in, end_hooks=hooks_of(work))
            case _:
                raise AssertionError(f'{work.path}: {work.palette_task} is no queued task')

    if inline_allowed:

        async def inline_call(ctx: perennial.AsyncWorkflowContext, work: Work, step_in: WorkIn) -> StepResult:
            match work.palette_task:
                case 'gen_task_none':
                    return await ctx.run_inline_step(tasks.gen_task_none, step_in, end_hooks=hooks_of(work))
                case 'gen_task_declared':
                    return await ctx.run_inline_step(tasks.gen_task_declared, step_in, end_hooks=hooks_of(work))
                case 'gen_task_loss':
                    return await ctx.run_inline_step(tasks.gen_task_loss, step_in, end_hooks=hooks_of(work))
                case 'gen_task_exponential':
                    return await ctx.run_inline_step(tasks.gen_task_exponential, step_in, end_hooks=hooks_of(work))
                case 'gen_task_slow':
                    return await ctx.run_inline_step(tasks.gen_task_slow, step_in, end_hooks=hooks_of(work))
                case _:
                    raise AssertionError(f'{work.path}: {work.palette_task} is no inline task')

    else:

        async def inline_call(ctx: perennial.AsyncWorkflowContext, work: Work, step_in: WorkIn) -> StepResult:
            raise AssertionError(f'{work.path}: this mode plan allows no inline step (`perennial check` refuses it)')

    async def database_call(ctx: perennial.AsyncWorkflowContext, work: Work, step_in: WorkIn) -> StepResult:
        match work.palette_task:
            case 'gen_db_step':
                return await ctx.run_database_step(tasks.gen_db_step, step_in, end_hooks=hooks_of(work))
            case 'gen_db_step_retry':
                return await ctx.run_database_step(tasks.gen_db_step_retry, step_in, end_hooks=hooks_of(work))
            case _:
                raise AssertionError(f'{work.path}: {work.palette_task} is no database step')

    async def start_call(ctx: perennial.AsyncWorkflowContext, work: Work) -> PendingStep:
        step_in = work_input(work, 'queued')
        match work.palette_task:
            case 'gen_task_none':
                return await ctx.start_step(tasks.gen_task_none, step_in, end_hooks=hooks_of(work))
            case 'gen_task_declared':
                return await ctx.start_step(tasks.gen_task_declared, step_in, end_hooks=hooks_of(work))
            case 'gen_task_loss':
                return await ctx.start_step(tasks.gen_task_loss, step_in, end_hooks=hooks_of(work))
            case 'gen_task_exponential':
                return await ctx.start_step(tasks.gen_task_exponential, step_in, end_hooks=hooks_of(work))
            case 'gen_task_slow':
                return await ctx.start_step(tasks.gen_task_slow, step_in, end_hooks=hooks_of(work))
            case 'gen_task_fanout':
                return await ctx.start_step(tasks.gen_task_fanout, step_in, end_hooks=hooks_of(work))
            case _:
                raise AssertionError(f'{work.path}: {work.palette_task} is no queued task')

    def once_of(key: SendKey) -> perennial.Once:
        match key.keep:
            case 'forever':
                return perennial.Once.forever(key.text)
            case 'long':
                return perennial.Once(key.text, keep=units(KEY_KEEP_LONG_UNITS))

    async def send_plain(ctx: perennial.AsyncWorkflowContext, work: Work, step_in: WorkIn) -> SendResult:
        match work.palette_task:
            case 'gen_task_none':
                return await ctx.send(tasks.gen_task_none, step_in)
            case 'gen_task_declared':
                return await ctx.send(tasks.gen_task_declared, step_in)
            case 'gen_task_loss':
                return await ctx.send(tasks.gen_task_loss, step_in)
            case 'gen_task_exponential':
                return await ctx.send(tasks.gen_task_exponential, step_in)
            case 'gen_task_slow':
                return await ctx.send(tasks.gen_task_slow, step_in)
            case 'gen_task_refuse':
                return await ctx.send(tasks.gen_task_refuse, step_in)
            case 'gen_task_wait':
                return await ctx.send(tasks.gen_task_wait, step_in)
            case _:
                raise AssertionError(f'{work.path}: {work.palette_task} cannot be sent')

    async def send_keyed(ctx: perennial.AsyncWorkflowContext, work: Work, step_in: WorkIn, once: perennial.Once) -> SendResult:
        match work.palette_task:
            case 'gen_task_none':
                return await ctx.send_keyed(tasks.gen_task_none, step_in, key=once)
            case 'gen_task_declared':
                return await ctx.send_keyed(tasks.gen_task_declared, step_in, key=once)
            case 'gen_task_loss':
                return await ctx.send_keyed(tasks.gen_task_loss, step_in, key=once)
            case 'gen_task_exponential':
                return await ctx.send_keyed(tasks.gen_task_exponential, step_in, key=once)
            case 'gen_task_slow':
                return await ctx.send_keyed(tasks.gen_task_slow, step_in, key=once)
            case 'gen_task_refuse':
                return await ctx.send_keyed(tasks.gen_task_refuse, step_in, key=once)
            case 'gen_task_wait':
                return await ctx.send_keyed(tasks.gen_task_wait, step_in, key=once)
            case _:
                raise AssertionError(f'{work.path}: {work.palette_task} cannot be sent')

    async def send_call(ctx: perennial.AsyncWorkflowContext, work: Work, key: SendKey | None, sender: str) -> str:
        """The answer word of one send, in the form of the model: `sent`, `replayed`, `key_conflict`, `run_limit_full`. A send
        that made or named a task run adds its ref to the send log."""
        step_in = work_input(work, 'queued')
        outcome = await (send_plain(ctx, work, step_in) if key is None else send_keyed(ctx, work, step_in, once_of(key)))
        match outcome:
            case perennial.Sent(run=run) | perennial.AlreadySent(run=run):
                send_log.append(SendRecord(sender, work.path, work.palette_task, run))
                return 'replayed' if isinstance(outcome, perennial.AlreadySent) else 'sent'
            case perennial.KeyConflict():
                return 'key_conflict'
            case perennial.NotSent(reason=perennial.RunLimitFull()):
                return 'run_limit_full'
            case _:
                return f'unmodelled {outcome!r}'

    async def start_root_call(ctx: perennial.AsyncWorkflowContext, child: Durable | Graph, key: SendKey | None, sender: str) -> str:
        """The answer word of one `StartRun`: `started`, `replayed`, `key_conflict`. A start that made or named a run adds its
        maker to the start log."""
        step_in = run_input(child)
        outcome: StartResult
        match child:
            case Durable(version=version):
                definition = gen_durable_v1 if version == 1 else gen_durable_v2
                outcome = await (
                    ctx.start(definition, step_in)
                    if key is None
                    else ctx.start_keyed(definition, step_in, key=once_of(key))
                )
            case Graph():
                outcome = await (
                    ctx.start(gen_graph, step_in) if key is None else ctx.start_keyed(gen_graph, step_in, key=once_of(key))
                )
        match outcome:
            case perennial.Started() | perennial.AlreadyStarted():
                start_log.append(StartRecord(sender, child.path))
                return 'replayed' if isinstance(outcome, perennial.AlreadyStarted) else 'started'
            case perennial.KeyConflict(run=_):
                return 'key_conflict'
            case _:
                return f'unmodelled {outcome!r}'

    async def run_child_call(ctx: perennial.AsyncWorkflowContext, child: Durable | Graph) -> ChildResult:
        match child:
            case Durable(version=1):
                return await ctx.run_child(gen_durable_v1, run_input(child))
            case Durable():
                return await ctx.run_child(gen_durable_v2, run_input(child))
            case Graph():
                return await ctx.run_child(gen_graph, run_input(child))

    async def start_child_call(ctx: perennial.AsyncWorkflowContext, child: Durable | Graph, keep_running: bool) -> PendingChild:
        at_parent_end = perennial.ChildAtParentEnd.KEEP_RUNNING if keep_running else perennial.ChildAtParentEnd.CANCEL
        match child:
            case Durable(version=1):
                return await ctx.start_child(gen_durable_v1, run_input(child), when_parent_ends=at_parent_end)
            case Durable():
                return await ctx.start_child(gen_durable_v2, run_input(child), when_parent_ends=at_parent_end)
            case Graph():
                return await ctx.start_child(gen_graph, run_input(child), when_parent_ends=at_parent_end)

    def after_failure(on_fail: OnFail, outcome: StepResult | ChildResult, path: str, state: RunState) -> StatementEnd:
        """What the body returns after a step or child: `None` to go on, or the end of the body."""
        if isinstance(outcome, perennial.Completed):
            return None
        match on_fail:
            case OnFailContinue():
                return None
            case OnFailReturnErr(code=code):
                return perennial.Err(GenError(error_code=code, path=path, trail=trail_of(state)))
            case OnFailReturnOutcome():
                return outcome

    def member_of(state: RunState, member: PendingMember | ArrivalMember) -> perennial.WaitMember[object]:
        match member:
            case PendingMember(label=label):
                return state.handles[label]
            case ArrivalMember(signal=signal, match_key=match_key):
                match signal:
                    case 'GenNote':
                        return GenNote.arrival() if match_key is None else KeyedGenNote.arrival(match_key=match_key)
                    case 'GenTight':
                        return GenTight.arrival() if match_key is None else KeyedGenTight.arrival(match_key=match_key)
                    case 'GenAsk':
                        return GenAsk.arrival() if match_key is None else KeyedGenAsk.arrival(match_key=match_key)
        raise AssertionError(f'unknown wait member {member!r}')

    async def wait_first_entry(ctx: perennial.AsyncWorkflowContext, state: RunState, stmt: WaitFirst, entry: JsonEntry) -> None:
        members = [member_of(state, member) for member in stmt.members]
        found = await ctx.wait_first_list(members, until=units(stmt.until))
        entry['s'] = 'wait_first'
        if isinstance(found, perennial.TimeReached):
            entry['winner'] = 'TIME_REACHED'
            return
        inner = found.answer
        member = stmt.members[found.index]
        entry['winner'] = member.label
        match member:
            case PendingMember():
                entry['view'] = view_of_outcome(inner)
            case ArrivalMember(signal=signal):
                assert isinstance(inner, perennial.SignalReceived), inner
                entry['signal'] = signal
                entry['payload'] = payload_text(inner.payload)

    async def read_call(ctx: perennial.AsyncWorkflowContext, kind: ReadKindName) -> str:
        """The answer of a context read, as text."""
        match kind:
            case 'now':
                return (await ctx.now()).isoformat()
            case 'new_id':
                return str(await ctx.new_id())
            case 'origin':
                return repr(ctx.origin())
            case 'root_origin':
                return repr(ctx.root_origin())
            case 'segment_steps_left':
                return str(ctx.segment_steps_left())
            case 'patch_applies':
                return str(await ctx.patch_applies(GEN_PATCH))

    async def execute(ctx: perennial.AsyncWorkflowContext, state: RunState, index: int, stmt: object, path: str) -> StatementEnd:  # SAFETY: `stmt` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
        """Runs one statement. Gives `None` to go on, or the end of the body."""
        entry: JsonEntry = {'i': index}
        match stmt:
            case RunStep(kind=kind, work=work, on_fail=on_fail):
                outcome = await step_call(ctx, kind, work)
                entry['s'] = 'run_step'
                entry['view'] = view_of_outcome(outcome)
                state.entries.append(entry)
                return after_failure(on_fail, outcome, path, state)
            case StartStep(label=label, work=work):
                state.handles[label] = await start_call(ctx, work)
            case StartStepList(label=label, works=works):
                state.handles[label] = [await start_call(ctx, work) for work in works]
            case RunChild(child=child, on_fail=on_fail):
                outcome = await run_child_call(ctx, child)
                entry['s'] = 'run_child'
                entry['view'] = view_of_outcome(outcome)
                state.entries.append(entry)
                return after_failure(on_fail, outcome, path, state)
            case StartChild(label=label, child=child, at_parent_end=at_parent_end):
                state.handles[label] = await start_child_call(ctx, child, at_parent_end == 'KEEP_RUNNING')
            case WaitFirst():
                await wait_first_entry(ctx, state, stmt, entry)
                state.entries.append(entry)
            case WaitAll(labels=labels):
                outcomes = await ctx.wait_all(*[state.handles[label] for label in labels])
                entry['s'] = 'wait_all'
                entry['views'] = [view_of_outcome(outcome) for outcome in outcomes]
                state.entries.append(entry)
            case WaitAllList(label=label):
                outcomes = await ctx.wait_all_list(state.handles[label])
                entry['s'] = 'wait_all_list'
                entry['views'] = [view_of_outcome(outcome) for outcome in outcomes]
                state.entries.append(entry)
            case StopSteps(labels=labels):
                await ctx.stop_steps(*[state.handles[label] for label in labels])
                entry['s'] = 'stop'
                state.entries.append(entry)
            case Sleep(units=count):
                await ctx.sleep(units(count))
                entry['s'] = 'sleep'
                state.entries.append(entry)
            case Publish(text=text):
                await ctx.publish(GEN_PUBLISHED, GenPublished(text=text))
                entry['s'] = 'publish'
                state.entries.append(entry)
            case Read(kind=kind):
                answer = await read_call(ctx, kind)
                read_log.append(ReadRecord(path, index, kind, answer))
                entry['s'] = 'read'
                entry['kind'] = kind
                state.entries.append(entry)
            case Send(work=work, key=key):
                entry['s'] = 'send'
                entry['answer'] = await send_call(ctx, work, key, path)
                state.entries.append(entry)
            case StartRun(child=child, key=key):
                entry['s'] = 'start_run'
                entry['answer'] = await start_root_call(ctx, child, key, path)
                state.entries.append(entry)
            case Record(text=text):
                recorded = await ctx.record(lambda: text)
                assert isinstance(recorded, perennial.Ok), recorded
                read_log.append(ReadRecord(path, index, 'record', recorded.value))
                entry['s'] = 'record'
                entry['value'] = recorded.value
                state.entries.append(entry)
            case _:
                raise AssertionError(f'{path}: unknown statement {stmt!r}')
        return None

    async def interpret_durable(ctx: perennial.AsyncWorkflowContext, value: RunIn) -> DurableEnd:
        spec = parse_durable(value.text)
        state = RunState(handles={}, entries=[])
        for index, stmt in enumerate(spec.body):
            ended = await execute(ctx, state, index, stmt, spec.path)
            if ended is not None:
                return ended
        match spec.ending:
            case ReturnOk():
                return perennial.Ok(RunSummary(path=spec.path, entries=tuple(entry_text(e) for e in state.entries)))
            case ReturnErr(code=code):
                return perennial.Err(GenError(error_code=code, path=spec.path, trail=trail_of(state)))
            case NewSegment(version=version, body=next_body, ending=next_ending):
                next_spec = Durable(spec.path, version, next_body, next_ending)
                target = gen_durable_v1 if version == 1 else gen_durable_v2
                made = ctx.new_segment(target, run_input(next_spec))
                match made:
                    case perennial.Ok(segment):
                        return segment
                    case perennial.Err() as refused:
                        raise AssertionError(f'{spec.path}: new_segment refused: {refused}')
            case BodyRaises():
                raise BodyRaised(f'{spec.path}: the body raises after its last statement')

    def join_of(join: Join, nodes: dict[str, Any]) -> perennial.Join:  # SAFETY: `nodes` maps a node name to the node that the graph builder returned: task, child and signal nodes of different types
        members = [nodes[ref.node].ended() if ref.ended else nodes[ref.node] for ref in join.refs]
        match join:
            case AllOf():
                return perennial.AllOf(*members)
            case AnyOf():
                return perennial.AnyOf(*members)
            case QuorumOf(k=k):
                return perennial.QuorumOf(k, *members)

    def waits_for_of(join: Join | None, nodes: dict[str, Any]) -> perennial.Join | None:  # SAFETY: `nodes` maps a node name to the node that the graph builder returned: task, child and signal nodes of different types
        return None if join is None else join_of(join, nodes)

    def task_node_input(node: TaskNode, nodes: dict[str, Any]) -> WorkIn:  # SAFETY: `nodes` maps a node name to the node that the graph builder returned: task, child and signal nodes of different types
        base = work_input(node.work, 'queued')
        value_nodes = [nodes[b.node] for b in node.bind if isinstance(b, ValueOf)]
        outcome_nodes = [nodes[b.node] for b in node.bind if not isinstance(b, ValueOf)]
        bind = tuple(BoundSpec(bound='value' if isinstance(b, ValueOf) else 'outcome', node=b.node) for b in node.bind)
        return WorkIn(
            path=base.path,
            script=tuple(script_step(entry) for entry in node.work.script),
            step_kind='queued',
            bind=bind,
            values=perennial.values_of(value_nodes),
            outcomes=perennial.outcomes_of(outcome_nodes),
        )

    def queue_of(queue: NodeQueue) -> perennial.Queue | None:
        match queue:
            case 'of_the_task':
                return None
            case 'not_in_definitions':
                return QUEUE_NOT_IN_DEFINITIONS

    def add_task_node(g: perennial.GraphBuilder, node: TaskNode, nodes: dict[str, Any]) -> perennial.Node:  # SAFETY: `nodes` maps a node name to the node that the graph builder returned: task, child and signal nodes of different types
        step_in = task_node_input(node, nodes)
        waits_for = waits_for_of(node.waits_for, nodes)
        queue = queue_of(node.queue)
        match node.work.palette_task:
            case 'gen_task_none':
                return g.task(node.id, tasks.gen_task_none, step_in, waits_for=waits_for, queue=queue, end_hooks=hooks_of(node.work))
            case 'gen_task_declared':
                return g.task(node.id, tasks.gen_task_declared, step_in, waits_for=waits_for, queue=queue, end_hooks=hooks_of(node.work))
            case 'gen_task_loss':
                return g.task(node.id, tasks.gen_task_loss, step_in, waits_for=waits_for, queue=queue, end_hooks=hooks_of(node.work))
            case 'gen_task_exponential':
                return g.task(node.id, tasks.gen_task_exponential, step_in, waits_for=waits_for, queue=queue, end_hooks=hooks_of(node.work))
            case 'gen_task_slow':
                return g.task(node.id, tasks.gen_task_slow, step_in, waits_for=waits_for, queue=queue, end_hooks=hooks_of(node.work))
            case 'gen_task_fanout':
                return g.task(node.id, tasks.gen_task_fanout, step_in, waits_for=waits_for, queue=queue, end_hooks=hooks_of(node.work))
            case _:
                raise AssertionError(f'{node.id}: {node.work.palette_task} is no queued task')

    # With a task left out of `other_targets`, the scan must not see the calls either, else it names each target itself.
    place_task_node = FunctionBehindAnObject(add_task_node) if graph_other_targets_without else add_task_node

    def add_child_node(g: perennial.GraphBuilder, node: ChildNode, nodes: dict[str, Any]) -> perennial.Node:  # SAFETY: `nodes` maps a node name to the node that the graph builder returned: task, child and signal nodes of different types
        waits_for = waits_for_of(node.waits_for, nodes)
        match node.child:
            case Durable(version=1):
                return g.child(node.id, gen_durable_v1, run_input(node.child), waits_for=waits_for)
            case Durable():
                return g.child(node.id, gen_durable_v2, run_input(node.child), waits_for=waits_for)
            case Graph():
                return g.child(node.id, gen_graph, run_input(node.child), waits_for=waits_for)

    def add_signal_node(g: perennial.GraphBuilder, node: SignalWaitNode, nodes: dict[str, Any]) -> perennial.Node:  # SAFETY: `nodes` maps a node name to the node that the graph builder returned: task, child and signal nodes of different types
        waits_for = waits_for_of(node.waits_for, nodes)
        match node.signal:
            case 'GenNote':
                return g.signal_wait(node.id, GenNote if node.match_key is None else KeyedGenNote, until=units(node.until), match_key=node.match_key, waits_for=waits_for)
            case 'GenTight':
                return g.signal_wait(node.id, GenTight if node.match_key is None else KeyedGenTight, until=units(node.until), match_key=node.match_key, waits_for=waits_for)
            case _:
                raise AssertionError(f'{node.id}: a graph takes no {node.signal} signal')

    def add_node(g: perennial.GraphBuilder, node: Node, nodes: dict[str, Any]) -> perennial.Node:  # SAFETY: `nodes` maps a node name to the node that the graph builder returned: task, child and signal nodes of different types
        match node:
            case TaskNode():
                return place_task_node(g, node, nodes)
            case ChildNode():
                return add_child_node(g, node, nodes)
            case SignalWaitNode():
                return add_signal_node(g, node, nodes)
            case SleepNode(id=node_id, units=count, waits_for=waits_for):
                return g.sleep(node_id, units(count), waits_for=waits_for_of(waits_for, nodes))
            case JoinNode(id=node_id, join=join):
                return g.join(node_id, join_of(join, nodes))

    def build_graph(g: perennial.GraphBuilder, value: RunIn) -> perennial.GraphEnd[NodeValue]:
        spec = parse_graph(value.text)
        nodes: dict[str, Any] = {}  # SAFETY: `nodes` maps a node name to the node that the graph builder returned: task, child and signal nodes of different types
        for node in spec.nodes:
            nodes[node.id] = add_node(g, node, nodes)
        return g.end(output=nodes[spec.end.output], completes_when=join_of(spec.end.completes_when, nodes))

    @perennial.durable_function(
        'gen_durable', version=1, execution=durable.execution, deadline=perennial.RunDeadline.NO_DEADLINE, signals=(GenNote, GenTight, GenAsk),
        published=(GEN_PUBLISHED,), patches=(GEN_PATCH,),
    )
    async def gen_durable_v1(ctx: perennial.AsyncWorkflowContext, value: RunIn) -> perennial.WorkflowResult[RunSummary, GenError]:
        # SAFETY: the interpreter returns the scripted body result, including a scripted not-completed outcome that the core accepts on purpose.
        return cast('perennial.WorkflowResult[RunSummary, GenError]', await interpret_durable(ctx, value))

    @perennial.durable_function(
        'gen_durable', version=2, execution=durable.execution, deadline=perennial.RunDeadline.NO_DEADLINE, signals=(GenNote, GenTight, GenAsk),
        published=(GEN_PUBLISHED,), patches=(GEN_PATCH,),
    )
    async def gen_durable_v2(ctx: perennial.AsyncWorkflowContext, value: RunIn) -> perennial.WorkflowResult[RunSummary, GenError]:
        # SAFETY: the interpreter returns the scripted body result, including a scripted not-completed outcome that the core accepts on purpose.
        return cast('perennial.WorkflowResult[RunSummary, GenError]', await interpret_durable(ctx, value))

    @perennial.graph(
        'gen_graph', version=1, execution=graph.execution, deadline=perennial.RunDeadline.NO_DEADLINE, signals=(GenNote, GenTight),
        check_inputs=check_inputs,
        other_targets=(
            *(
                listed
                for name, listed in (
                    ('gen_task_none', tasks.gen_task_none),
                    ('gen_task_declared', tasks.gen_task_declared),
                    ('gen_task_loss', tasks.gen_task_loss),
                    ('gen_task_exponential', tasks.gen_task_exponential),
                    ('gen_task_slow', tasks.gen_task_slow),
                    ('gen_task_fanout', tasks.gen_task_fanout),
                    ('gen_hook_task', tasks.gen_hook_task),
                )
                if name not in graph_other_targets_without
            ),
            gen_durable_v1,
            gen_durable_v2,
        ),
    )
    def gen_graph(g: perennial.GraphBuilder, value: RunIn) -> perennial.GraphEnd[NodeValue]:
        return build_graph(g, value)

    targets = (
        tasks.gen_task_none, tasks.gen_task_declared, tasks.gen_task_loss, tasks.gen_task_exponential,
        tasks.gen_task_slow, tasks.gen_task_fanout, tasks.gen_task_refuse, tasks.gen_task_wait,
        tasks.gen_db_step, tasks.gen_db_step_retry, tasks.gen_hook_task,
        gen_durable_v1, gen_durable_v2, gen_graph,
    )
    # SAFETY: the generated test sets the wait targets of the generated durable functions; no public setter exists
    gen_durable_v1._other_targets = targets  # pyright: ignore[reportPrivateUsage]
    # SAFETY: the generated test sets the wait targets of the generated durable functions; no public setter exists
    gen_durable_v2._other_targets = targets  # pyright: ignore[reportPrivateUsage]
    return WorkflowSet(durable_v1=gen_durable_v1, durable_v2=gen_durable_v2, graph=gen_graph)
