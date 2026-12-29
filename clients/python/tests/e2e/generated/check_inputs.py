"""The three graphs that `perennial check` builds from the palette graph (`check_inputs`, design 1.2).

Together they hold every node kind, every join kind, bound values and outcomes, a signal wait and both child forms.
"""

from __future__ import annotations

from typing import Final

from tests.e2e.generated.case import (
    AllOf,
    AnyOf,
    ChildNode,
    Durable,
    Graph,
    GraphEnd,
    JoinNode,
    OutcomeOf,
    QuorumOf,
    Ref,
    ReturnOk,
    ScriptOk,
    SignalWaitNode,
    SleepNode,
    TaskNode,
    ValueOf,
    Work,
)
from tests.e2e.generated.palette_types import RunIn
from tests.e2e.generated.program_text import run_input


def _work(path: str, palette_task: str = 'gen_task_none') -> Work:
    assert palette_task == 'gen_task_none' or palette_task.startswith('gen_task_'), palette_task
    return Work(path=path, palette_task=palette_task, script=(ScriptOk(),))  # type: ignore[arg-type]  # SAFETY: the assert above checks the name against the palette task names; `Work` types it as the closed `PaletteTaskName`


_PLAIN: Final = Graph(
    path='check1',
    nodes=(TaskNode(id='n0', work=_work('check1.n0'), waits_for=None, bind=()),),
    end=GraphEnd(output='n0', completes_when=AllOf((Ref('n0', False),))),
)

_JOINED: Final = Graph(
    path='check2',
    nodes=(
        TaskNode(id='n0', work=_work('check2.n0'), waits_for=None, bind=()),
        SleepNode(id='n1', units=1, waits_for=AllOf((Ref('n0', False),))),
        JoinNode(id='n2', join=AnyOf((Ref('n0', False), Ref('n1', False)))),
        TaskNode(
            id='n3',
            work=_work('check2.n3', 'gen_task_declared'),
            waits_for=AllOf((Ref('n0', False), Ref('n1', True))),
            bind=(ValueOf('n0'), OutcomeOf('n1')),
        ),
    ),
    end=GraphEnd(output='n3', completes_when=AllOf((Ref('n3', False), Ref('n2', False)))),
)

_NESTED: Final = Graph(
    path='check3',
    nodes=(
        SignalWaitNode(id='n0', signal='GenNote', match_key='k', until=1, waits_for=None),
        ChildNode(
            id='n1',
            child=Durable(path='check3.n1', version=1, body=(), ending=ReturnOk()),
            waits_for=None,
        ),
        ChildNode(id='n2', child=_PLAIN, waits_for=AllOf((Ref('n1', True),))),
        TaskNode(
            id='n3',
            work=_work('check3.n3', 'gen_task_loss'),
            waits_for=QuorumOf(2, (Ref('n0', True), Ref('n1', False), Ref('n2', True))),
            bind=(OutcomeOf('n0'), OutcomeOf('n1'), OutcomeOf('n2')),
        ),
    ),
    end=GraphEnd(output='n3', completes_when=AllOf((Ref('n3', False),))),
)

CHECK_INPUTS: Final[tuple[RunIn, RunIn, RunIn]] = (run_input(_PLAIN), run_input(_JOINED), run_input(_NESTED))
