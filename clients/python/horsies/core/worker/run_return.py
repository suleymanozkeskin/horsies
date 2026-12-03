"""What one run of a task returned, and whether it set its row RUNNING.

Every kind of child uses these: an isolated child (``child_runner``), a seat
of a shared async child, and a seat of a shared thread child. The end of a
run writes the finalizing marker only after a ``SetRunning`` run, and only
when the run has ended, through the core handle of the child
(``child_runner.mark_run_finalizing``). This module is pure.

A child whose core stopped ends itself, at the first core call that meets
the stop:

- At the start of a run: ``CoreStoppedBeforeStart``. The child reports it as
  ``OWNERSHIP_UNCONFIRMED`` and then ends itself.
- In the body: a body that the refusal ended (``BodyInterrupted``) has no
  result. The child ends itself at once and reports nothing.
- At the finalizing marker after a body that finished
  (``MarkerMetStoppedCore``): the run reports its result
  (``CoreStoppedAfterBody``), and then the child ends itself.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Literal, assert_never

from horsies._core import (
    CoreStopped,
    EncodedText,
    ForkedAfterCoreStart,
    RunWorkflowNode,
)

type StopReason = Literal[
    'CLAIM_LOST',
    'OWNERSHIP_UNCONFIRMED',
    'WORKFLOW_STOPPED',
    'TASK_EXPIRED',
    'NODE_NOT_LINKED',
    'ORPHAN_CANCELLED',
    'START_REFUSED',
]
"""Why a run stopped before it set its row RUNNING, as the frame names it:

- ``CLAIM_LOST``: the claim is gone (another owner, generation or status,
  or a lapsed lease).
- ``OWNERSHIP_UNCONFIRMED``: the start failed or did not answer; the worker
  releases the claim.
- ``WORKFLOW_STOPPED``: the workflow of the task is paused or cancelled.
- ``TASK_EXPIRED``: the deadline of the task passed before the start.
- ``NODE_NOT_LINKED``: no node links the task, and the orphan self-heal is
  off; the row stays CLAIMED.
- ``ORPHAN_CANCELLED``: no node links the task, and the stop cancelled it.
- ``START_REFUSED``: the start statement was refused with a cause that no
  resend clears; no task code ran; the worker charges the attempt
  ``START_REFUSED`` under the retry policy of the task.
"""


type ResultText = str | EncodedText
"""The JSON text of a result envelope: a ``str``, or the ``EncodedText`` that
the encoder of the core wrote (``encode_ok_value``), which Python holds no
``str`` of."""


@dataclass(frozen=True, slots=True)
class RefusedValue:
    """What an envelope above the bound holds: the task's ok value."""


@dataclass(frozen=True, slots=True)
class RefusedError:
    """What an envelope above the bound holds: a task error. ``error_code``
    is the text of its code, as ``ResultFailed.error_code``."""

    error_code: str


type RefusedOutcome = RefusedValue | RefusedError
"""What a result envelope holds, as the over-bound error names it when the
envelope is above the bound (``refused_outcome`` in its data)."""


@dataclass(frozen=True, slots=True)
class ResultEnvelope:
    """The run produced its result envelope: the task's value or its task
    error, as the JSON text that the worker stores.

    ``refused`` says what the envelope holds. Only a refusal reads it
    (``bounded_envelope``); a constructor of an error envelope names it, and
    the default is a value.
    """

    text: ResultText
    refused: RefusedOutcome = RefusedValue()


def refused_of(outcome: ResultOutcome) -> RefusedOutcome:
    """What an envelope that holds ``outcome`` refuses when it is above the
    bound. Pure."""
    match outcome:
        case ResultSucceeded():
            return RefusedValue()
        case ResultFailed(error_code=error_code):
            return RefusedError(error_code)
        case _ as unreachable:
            assert_never(unreachable)


@dataclass(frozen=True, slots=True)
class ResultSucceeded:
    """The envelope holds the task's value."""


@dataclass(frozen=True, slots=True)
class RaisedInRun:
    """An exception left the body or the steps of the run, and the run
    mapped it to its task error. ``exception`` is the live exception."""

    exception: BaseException


@dataclass(frozen=True, slots=True)
class NothingRaised:
    """The task error holds no live exception: the body returned the error,
    or the run built it before the body (a resolve or decode failure)."""


@dataclass(frozen=True, slots=True)
class ResultFailed:
    """The envelope holds a task error. ``error_code`` is the text of its
    code: the value of a built-in code, or the custom code."""

    error_code: str
    raised: RaisedInRun | NothingRaised


type ResultOutcome = ResultSucceeded | ResultFailed
"""What the envelope of a run holds: the task's value or a task error."""


@dataclass(frozen=True, slots=True)
class EncodedResult:
    """The envelope of a run and what it holds. The run reads ``outcome``
    where it builds the envelope, so nothing decodes the envelope text
    again; the frame takes ``envelope`` only."""

    envelope: ResultEnvelope
    outcome: ResultOutcome


@dataclass(frozen=True, slots=True)
class InWorkflow:
    """The node at ``node_index`` of the workflow ``workflow_id`` links the
    task, in the tree whose top-level workflow is ``root_workflow_id`` (the
    workflow itself for a top-level workflow)."""

    workflow_id: uuid.UUID
    node_index: int
    root_workflow_id: uuid.UUID


@dataclass(frozen=True, slots=True)
class NotInWorkflow:
    """No workflow node links the task: a task of a send or a schedule."""


type RunWorkflow = InWorkflow | NotInWorkflow
"""The workflow node that links a started task."""


def run_workflow_of(workflow: RunWorkflowNode | Literal['NOT_IN_WORKFLOW']) -> RunWorkflow:
    """The workflow node of a start (``core.AttemptStarted.workflow``),
    frozen. Pure."""
    match workflow:
        case 'NOT_IN_WORKFLOW':
            return NotInWorkflow()
        case RunWorkflowNode(
            workflow_id=workflow_id,
            node_index=node_index,
            root_workflow_id=root_workflow_id,
        ):
            return InWorkflow(
                workflow_id=workflow_id,
                node_index=node_index,
                root_workflow_id=root_workflow_id,
            )
        case _ as unreachable:
            assert_never(unreachable)


@dataclass(frozen=True, slots=True)
class StartedRunning:
    """The start write set the row RUNNING. ``started_at`` is the time that
    ``horsies_start_attempt`` returned for it, on the database clock (an
    aware ``datetime``): the frame that ends the run reports it.
    ``workflow`` is the node that links the task, read with the node row
    that the start locks."""

    started_at: datetime
    workflow: RunWorkflow


@dataclass(frozen=True, slots=True)
class SetRunning:
    """The run set its row RUNNING at ``started_at``, then ended with
    ``result``: the body ran, or a refusal or a resolve error ended it after
    the RUNNING update. The end of the run writes the finalizing marker when
    one is due."""

    result: ResultEnvelope
    started_at: datetime


@dataclass(frozen=True, slots=True)
class StoppedBeforeRunning:
    """The run ended before it set its row RUNNING, for ``reason``. No task
    code ran, and no marker follows."""

    reason: StopReason


@dataclass(frozen=True, slots=True)
class CoreStoppedBeforeStart:
    """The core of this child stopped before the run set its row RUNNING:
    the start raised ``CoreStopped``, the error of a panic in a core
    background task. No task code ran, and no marker follows.

    The frame reports the stop as ``OWNERSHIP_UNCONFIRMED``, so the worker
    releases the claim with no attempt charged. Once that frame is written,
    the child ends itself with ``CORE_STOPPED_EXIT_CODE``
    (``child_main.end_child_after_core_refusal``), and the worker starts a
    new child."""

    stopped: CoreStopped


class CancelledBody(Enum):
    """Whether the body of a run that an operator cancelled ran."""

    RAN = 'RAN'
    """The body ran and has ended; what it returned is dropped."""

    NOT_STARTED = 'NOT_STARTED'
    """The cancel came after the start write and before the body: the child
    did not start the body."""


@dataclass(frozen=True, slots=True)
class RunCancelled:
    """An operator cancel reached the run after its start write set the row
    RUNNING at ``started_at``, and before the end of the run was fixed. The
    cancel statement moved the row to history and recorded the attempt as
    ``CANCELLED``, so what the body returned is dropped, and no finalizing
    marker follows (the row is gone). ``body`` says whether the body ran."""

    body: CancelledBody
    started_at: datetime


type RunReturn = SetRunning | StoppedBeforeRunning | CoreStoppedBeforeStart | RunCancelled
"""What the run of one task returned."""


type CoreRefusal = CoreStopped | ForkedAfterCoreStart
"""A refusal of the core of this process that no later call clears: the
core stopped after a panic in one of its background tasks, or this process
is a fork of the process where it started."""


@dataclass(frozen=True, slots=True)
class BodyInterrupted:
    """A refusal of the core of this child ended the body of the run after
    its RUNNING update: the task error of the body holds ``refusal`` as its
    exception, because a core call of the body raised it and the body let
    it out, or returned it as its error. The body has no result of its own.

    The child ends itself at once with ``CORE_STOPPED_EXIT_CODE`` and
    reports nothing, so the worker takes the crashed-child path
    (``WORKER_CRASHED``) and the retry policy of the task applies."""

    refusal: CoreRefusal


@dataclass(frozen=True, slots=True)
class MarkerDone:
    """The finalizing marker of a run was written, or the child logged why
    it was skipped or failed. The child serves on."""


@dataclass(frozen=True, slots=True)
class MarkerMetStoppedCore:
    """The finalizing marker after a body that finished raised
    ``CoreStopped``: the core of the child stopped during the body or after
    it. The run reports its result (``CoreStoppedAfterBody``), and then the
    child ends itself."""

    stopped: CoreStopped


type MarkerEnd = MarkerDone | MarkerMetStoppedCore
"""How the finalizing marker of a run ended. A fork of a child
(``ForkedAfterCoreStart``) does not return from the marker: it ends at once
and writes no frame."""


@dataclass(frozen=True, slots=True)
class CoreStoppedAfterBody:
    """The body of the run finished with ``result``, and the finalizing
    marker after it met the stopped core of the child (``stopped``).

    The frame reports ``result`` as for any run, and the worker writes it.
    Once that frame is written, the child ends itself with
    ``CORE_STOPPED_EXIT_CODE``, and the worker starts a new child."""

    result: ResultEnvelope
    stopped: CoreStopped


def end_after_marker(
    result: ResultEnvelope,
    marker: MarkerEnd,
) -> ResultEnvelope | CoreStoppedAfterBody:
    """The end that a run whose body finished with ``result`` reports after
    its finalizing marker ended with ``marker``. Pure."""
    match marker:
        case MarkerDone():
            return result
        case MarkerMetStoppedCore(stopped=stopped):
            return CoreStoppedAfterBody(result=result, stopped=stopped)
        case _ as unreachable:
            assert_never(unreachable)
