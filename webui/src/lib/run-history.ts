// The events of a workflow run in words: the lane of each, what became of the
// thing that it is about, and one line of text.

import { assertNever } from '@/lib/exhaustive';
import { statusLabel } from '@/lib/status-utils';
import type { CommandNotice, OptionalReason, WorkflowEndCauseNotice, WorkflowRunNotice } from '@/types/history-events';
import type { HistoryEvent } from '@/types/api';

export const LANES = ['run', 'commands', 'signals', 'steps', 'turns'] as const;
export type Lane = (typeof LANES)[number];

export const TONES = ['started', 'arrived', 'succeeded', 'failed', 'stopped', 'held', 'turn', 'other'] as const;
export type Tone = (typeof TONES)[number];

export interface EventWords {
  lane: Lane;
  tone: Tone;
  text: string;
}

/** The names of the steps that the page knows, by the number of the step. */
export type StepNames = ReadonlyMap<number, string>;

const stepText = (step: number, names: StepNames): string => {
  const name = names.get(step);
  return name === undefined ? `step ${step}` : `step ${step} ${name}`;
};

const reasonText = (reason: OptionalReason): string => (reason.type === 'Present' ? `: ${reason.value}` : '');

function issuerText(command: CommandNotice): string {
  if (command.type === 'NoCommand') {
    return '';
  }
  switch (command.issued_by.type) {
    case 'Operator':
      return ' by an operator';
    case 'TaskRun':
      return ' by a task run';
    case 'DurableRun':
      return ' by a workflow run';
  }
}

/** Why the run ended so. An error keeps the spelling of its code. */
function causeText(cause: WorkflowEndCauseNotice): string {
  switch (cause.type) {
    case 'NoCause':
      return '';
    case 'BuiltIn':
    case 'DeclaredError':
      return `, ${cause.code}`;
    case 'WorkflowFailure':
    case 'Cancel':
    case 'Deadline':
      return `, ${statusLabel(cause.cause)}`;
  }
}

const RUN_END_TONES = { COMPLETED: 'succeeded', FAILED: 'failed', CANCELLED: 'stopped', DEADLINE_PASSED: 'failed' } as const;

const STEP_TONES = {
  PENDING: 'other',
  READY: 'other',
  STARTED: 'started',
  SUCCEEDED: 'succeeded',
  FAILED: 'failed',
  SKIPPED: 'stopped',
  CANCELLED: 'stopped',
  KEPT_RUNNING: 'other',
} as const;

const STATE_TONES = {
  ACTIVE: 'started',
  PAUSED: 'held',
  QUARANTINED: 'held',
  QUARANTINED_WHILE_PAUSED: 'held',
  ENDING: 'stopped',
  QUARANTINED_WHILE_ENDING: 'held',
  ENDED: 'other',
} as const;

/** How a turn ends when nothing went wrong. */
const TURN_IN_ORDER: ReadonlySet<string> = new Set(['SUSPENDED', 'RE_ARMED', 'YIELDED', 'WORKFLOW_RUN_ENDED', 'NEW_SEGMENT']);

export function eventWords(event: WorkflowRunNotice, names: StepNames): EventWords {
  switch (event.type) {
    case 'Started':
      return { lane: 'run', tone: 'started', text: `started, version ${event.workflow_version}` };
    case 'Ended':
      return { lane: 'run', tone: RUN_END_TONES[event.end], text: `ended: ${statusLabel(event.end)}${causeText(event.cause)}${reasonText(event.reason)}` };
    case 'StateChanged':
      return { lane: 'run', tone: STATE_TONES[event.state], text: `${statusLabel(event.cause)}${reasonText(event.reason)}` };
    case 'Quarantined':
      return { lane: 'run', tone: 'held', text: `quarantined: ${statusLabel(event.reason)}` };
    case 'EndRequested':
      return { lane: 'commands', tone: 'arrived', text: `end requested${event.reason.type === 'Given' ? `: ${event.reason.value}` : ''}` };
    case 'CommandApplied':
      return { lane: 'commands', tone: 'arrived', text: `${statusLabel(event.action)}${issuerText(event.command)}${reasonText(event.reason)}` };
    case 'VersionMoved':
      return { lane: 'commands', tone: 'succeeded', text: `moved to version ${event.version}` };
    case 'VersionMoveRefused':
      return { lane: 'commands', tone: 'failed', text: `not moved to version ${event.version}: ${event.detail}` };
    case 'SignalAccepted':
      return { lane: 'signals', tone: 'arrived', text: `${event.signal} arrived${event.delivery === 'BUFFERED' ? ', buffered' : ''}` };
    case 'SignalConsumed':
      return { lane: 'signals', tone: 'succeeded', text: `${event.signal} taken by ${stepText(event.step, names)}` };
    case 'SignalNotConsumedAtEnd':
      return { lane: 'signals', tone: 'stopped', text: `${event.signal} not taken before the end` };
    case 'DuplicateInboxItemDropped':
      return { lane: 'signals', tone: 'other', text: `second copy dropped: ${statusLabel(event.item_kind)}` };
    case 'StepRecorded':
      return { lane: 'steps', tone: STEP_TONES[event.state], text: `${stepText(event.step, names)}, ${statusLabel(event.kind)}: ${statusLabel(event.state)}` };
    case 'ChildStepKeptRunning':
      return { lane: 'steps', tone: 'other', text: `${stepText(event.step, names)}: child run kept running` };
    case 'EndHookNotStarted':
      return { lane: 'run', tone: 'failed', text: `end hook ${event.hook} not started: ${statusLabel(event.cause)}` };
    case 'WakeUpEnded': {
      const steps = `${event.steps_recorded} ${event.steps_recorded === 1 ? 'step' : 'steps'}`;
      return {
        lane: 'turns',
        tone: TURN_IN_ORDER.has(event.ended_how) ? 'turn' : 'failed',
        text: `turn on worker ${event.worker_id}, ${steps}: ${statusLabel(event.ended_how)}`,
      };
    }
    default:
      return assertNever(event, 'the history of a run');
  }
}

export interface HistoryRow extends EventWords {
  atMs: number;
}

/** The rows of `events`, which come in the order of their time. */
export const historyRows = (events: readonly HistoryEvent[], names: StepNames, msOf: (at: string) => number): HistoryRow[] =>
  events.map(({ at, event }) => ({ atMs: msOf(at), ...eventWords(event, names) }));
