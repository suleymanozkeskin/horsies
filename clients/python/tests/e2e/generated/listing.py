"""A case as readable text for a report (design 5, output). It shows every fact of the case text, in a fixed order.

`listing(case)` is pure: the same case gives the same text. The text is for people; the case text (canonical JSON) stays the
form that is saved and parsed.
"""

from __future__ import annotations

from tests.e2e.generated.case import (
    KeyedStart,
    MoveToVersion,
    NewSegment,
    PlainStart,
    RepeatStart,
    AllOf,
    AnyOf,
    ArrivalMember,
    Behaviour,
    BodyRaises,
    Case,
    ChildNode,
    Durable,
    Graph,
    Join,
    JoinNode,
    Member,
    Node,
    NodeQueue,
    OnFail,
    OnFailContinue,
    OnFailReturnErr,
    OnFailReturnOutcome,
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
    CancelRun,
    PauseRun,
    ResumeRun,
    EventKind,
    SendSignal,
    SignalWaitNode,
    Publish,
    Read,
    Record,
    Send,
    Sleep,
    SleepNode,
    StartChild,
    StartRun,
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
)

INDENT = '  '


def behaviour_text(behaviour: Behaviour) -> str:
    match behaviour:
        case ScriptOk():
            return 'ok'
        case ScriptDeclaredError(code=code):
            return f'err {code}'
        case ScriptRaises():
            return 'raises'


def work_text(work: Work) -> str:
    script = ', '.join(behaviour_text(b) for b in work.script)
    hook = '; step end hook' if work.hook else ''
    return f'{work.palette_task} {work.path} script [{script}]{hook}'


def on_fail_text(on_fail: OnFail) -> str:
    match on_fail:
        case OnFailContinue():
            return 'continue'
        case OnFailReturnErr(code=code):
            return f'return err {code}'
        case OnFailReturnOutcome():
            return 'return the outcome'


def key_text(key: str | None) -> str:
    return 'no key' if key is None else f'key {key}'


def member_text(member: Member) -> str:
    match member:
        case PendingMember(label=label):
            return f'end of {label}'
        case ArrivalMember(label=label, signal=signal, match_key=key):
            return f'{label} = arrival of {signal} ({key_text(key)})'


def child_lines(child: Run, depth: int) -> list[str]:
    return run_lines(child, depth)


def stmt_lines(index: int, stmt: Stmt, depth: int) -> list[str]:
    pad = INDENT * depth
    match stmt:
        case RunStep(kind=kind, work=work, on_fail=on_fail):
            return [f'{pad}{index}: run step ({kind}) {work_text(work)}; on failure {on_fail_text(on_fail)}']
        case StartStep(label=label, work=work):
            return [f'{pad}{index}: start step {label} = {work_text(work)}']
        case StartStepList(label=label, works=works, limit=limit):
            return [f'{pad}{index}: start list {label} (limit {limit}):', *(f'{pad}{INDENT}{work_text(w)}' for w in works)]
        case RunChild(child=child, on_fail=on_fail):
            return [f'{pad}{index}: run child; on failure {on_fail_text(on_fail)}', *child_lines(child, depth + 1)]
        case StartChild(label=label, child=child, at_parent_end=at_end):
            return [f'{pad}{index}: start child {label} (at parent end {at_end})', *child_lines(child, depth + 1)]
        case WaitFirst(members=members, until=until):
            return [f'{pad}{index}: wait for the first of [{"; ".join(member_text(m) for m in members)}] until {until}']
        case WaitAll(labels=labels):
            return [f'{pad}{index}: wait for all of [{", ".join(labels)}]']
        case WaitAllList(label=label):
            return [f'{pad}{index}: wait for all of list {label}']
        case StopSteps(labels=labels):
            return [f'{pad}{index}: stop [{", ".join(labels)}]']
        case Sleep(units=units):
            return [f'{pad}{index}: sleep {units}']
        case Publish(text=text):
            return [f'{pad}{index}: publish {text}']
        case Read(kind=kind):
            return [f'{pad}{index}: read {kind}']
        case Record(text=text):
            return [f'{pad}{index}: record {text}']
        case Send(work=work, key=key):
            keyed = 'no key' if key is None else f'key {key.text} (keep {key.keep})'
            return [f'{pad}{index}: send (not waited) {work_text(work)}; {keyed}']
        case StartRun(child=child, key=key):
            keyed = 'no key' if key is None else f'key {key.text} (keep {key.keep})'
            return [f'{pad}{index}: start a run of its own (not waited); {keyed}', *child_lines(child, depth + 1)]


def ref_text(ref: Ref) -> str:
    return f'{ref.node} {"ended" if ref.ended else "completed"}'


def join_text(join: Join | None) -> str:
    match join:
        case None:
            return 'nothing'
        case AllOf(refs=refs):
            return 'all of [' + ', '.join(map(ref_text, refs)) + ']'
        case AnyOf(refs=refs):
            return 'any of [' + ', '.join(map(ref_text, refs)) + ']'
        case QuorumOf(k=k, refs=refs):
            return f'{k} of [' + ', '.join(map(ref_text, refs)) + ']'


def node_queue_text(queue: NodeQueue) -> str:
    match queue:
        case 'of_the_task':
            return ''
        case 'not_in_definitions':
            return ' on a queue that the definitions do not have'


def node_lines(node: Node, depth: int) -> list[str]:
    pad = INDENT * depth
    match node:
        case TaskNode(id=node_id, work=work, waits_for=join, bind=bind, queue=queue):
            bound = ', '.join(f'value of {b.node}' if isinstance(b, ValueOf) else f'outcome of {b.node}' for b in bind)
            suffix = f'; binds [{bound}]' if bind else ''
            return [f'{pad}node {node_id}: task {work_text(work)}{node_queue_text(queue)}; waits for {join_text(join)}{suffix}']
        case ChildNode(id=node_id, child=child, waits_for=join):
            return [f'{pad}node {node_id}: child; waits for {join_text(join)}', *child_lines(child, depth + 1)]
        case SignalWaitNode(id=node_id, signal=signal, match_key=key, until=until, waits_for=join):
            return [f'{pad}node {node_id}: wait for {signal} ({key_text(key)}) until {until}; waits for {join_text(join)}']
        case SleepNode(id=node_id, units=units, waits_for=join):
            return [f'{pad}node {node_id}: sleep {units}; waits for {join_text(join)}']
        case JoinNode(id=node_id, join=join):
            return [f'{pad}node {node_id}: join {join_text(join)}']


def run_lines(run: Run, depth: int) -> list[str]:
    pad = INDENT * depth
    match run:
        case Durable(path=path, version=version, body=body, ending=ending):
            lines = [f'{pad}durable {path} version {version}:']
            for index, stmt in enumerate(body):
                lines.extend(stmt_lines(index, stmt, depth + 1))
            match ending:
                case ReturnOk():
                    lines.append(f'{pad}{INDENT}ends: return ok')
                case ReturnErr(code=code):
                    lines.append(f'{pad}{INDENT}ends: return err {code}')
                case NewSegment(version=next_version, body=next_body, ending=next_ending):
                    lines.append(f'{pad}{INDENT}ends: a new segment of version {next_version}:')
                    for next_index, next_stmt in enumerate(next_body):
                        lines.extend(stmt_lines(next_index, next_stmt, depth + 2))
                    match next_ending:
                        case ReturnOk():
                            lines.append(f'{pad}{INDENT}{INDENT}next ends: return ok')
                        case ReturnErr(code=code):
                            lines.append(f'{pad}{INDENT}{INDENT}next ends: return err {code}')
                        case _:
                            lines.append(f'{pad}{INDENT}{INDENT}next ends: the body raises')
                case BodyRaises():
                    lines.append(f'{pad}{INDENT}ends: the body raises (the run is blocked until an outside cancel)')
            return lines
        case Graph(path=path, nodes=nodes, end=end):
            lines = [f'{pad}graph {path}:']
            for node in nodes:
                lines.extend(node_lines(node, depth + 1))
            lines.append(f'{pad}{INDENT}ends: output of {end.output} when {join_text(end.completes_when)}')
            return lines


def event_text(window: int, event: EventKind) -> str:
    match event:
        case SendSignal():
            dedup = 'no dedup key' if event.dedup_key is None else f'dedup key {event.dedup_key}'
            return f'window {window}: send {event.signal} to {event.path} (payload {event.payload}, {key_text(event.match_key)}, {dedup})'
        case CancelRun(path=path, running_steps=running_steps):
            return f'window {window}: cancel {path} ({running_steps})'
        case PauseRun(path=path):
            return f'window {window}: pause {path}'
        case ResumeRun(path=path):
            return f'window {window}: resume {path}'
        case MoveToVersion(path=path, version=version):
            return f'window {window}: move {path} to version {version}'
        case RepeatStart(path=path, same_input=same_input):
            return f'window {window}: start {path} again with its key and ' + ('the same input' if same_input else 'another input')


def listing(case: Case) -> str:
    """The case as lines: header, program, events, faults."""
    lines = [f'case seed {case.seed}  generator version {case.gen_version}  mode {case.mode}  runtime {case.runtime}']
    lines.extend(run_lines(case.program, 0))
    match case.root_start:
        case PlainStart():
            pass
        case KeyedStart(lose_first_reply=lose):
            lines.append('root start: keyed' + (', the reply of the first call is lost once' if lose else ''))
    if case.root_send is not None:
        root_send = case.root_send
        lines.append(
            f'root send: keyed {work_text(root_send.work)}; key {root_send.key.text} (keep {root_send.key.keep})'
            + (', the reply of the first call is lost once' if root_send.lose_first_reply else '')
        )
    lines.append('events:' + ('' if case.events else ' none'))
    lines.extend(f'{INDENT}{event_text(e.window, e.kind)}' for e in case.events)
    lines.append('faults:' + ('' if case.faults else ' none'))
    lines.extend(f'{INDENT}before engine step {f.step_index}: arm {f.point}' for f in case.faults)
    return '\n'.join(lines)
