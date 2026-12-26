import { describe, expect, it } from 'vitest';

import { eventWords } from '@/lib/run-history';
import type { WorkflowRunNotice } from '@/types/history-events';

const run = 'r';
const NONE = { command: { type: 'NoCommand' }, reason: { type: 'Absent' } } as const;
const BY_OPERATOR = { command: { type: 'Command', command_id: 'c', issued_by: { type: 'Operator' } }, reason: { type: 'Present', value: 'wrong address' } } as const;
const TURN = {
  type: 'WakeUpEnded',
  run,
  generation: 7,
  began_at: '',
  ended_at: '',
  worker_id: 3,
  steps_recorded: 1,
  exit_kind: { type: 'Absent' },
  exit_value: { type: 'Absent' },
} as const;

const CASES: [WorkflowRunNotice, string, string, string][] = [
  [{ type: 'Started', run, workflow_name: 'w', workflow_version: 2, origin: { type: 'SentByCaller' } }, 'run', 'started', 'started, version 2'],
  [{ type: 'Ended', run, event_seq: 1, end: 'COMPLETED', cause: { type: 'NoCause' }, ...NONE }, 'run', 'succeeded', 'ended: completed'],
  [{ type: 'Ended', run, event_seq: 1, end: 'CANCELLED', cause: { type: 'Cancel', cause: 'CANCELLED_BY_OPERATOR' }, ...BY_OPERATOR }, 'run', 'stopped', 'ended: cancelled, cancelled by operator: wrong address'],
  [{ type: 'Ended', run, event_seq: 1, end: 'FAILED', cause: { type: 'DeclaredError', code: 'CardDeclined' }, ...NONE }, 'run', 'failed', 'ended: failed, CardDeclined'],
  [{ type: 'StateChanged', run, event_seq: 1, cause: 'PAUSED_BY_OPERATOR', state: 'PAUSED', ...NONE }, 'run', 'held', 'paused by operator'],
  [{ type: 'Quarantined', run, quarantine_seq: 1, reason: 'JOURNAL_MISMATCH', since: '' }, 'run', 'held', 'quarantined: journal mismatch'],
  [{ type: 'EndHookNotStarted', run, step: { type: 'Absent' }, hook: 1, cause: 'RUN_LIMIT_FULL' }, 'run', 'failed', 'end hook 1 not started: run limit full'],
  [{ type: 'EndRequested', run, window_ends_at: '', reason: { type: 'Given', value: 'deploy' } }, 'commands', 'arrived', 'end requested: deploy'],
  [{ type: 'CommandApplied', run, event_seq: 1, action: 'RESUME', ...BY_OPERATOR }, 'commands', 'arrived', 'resume by an operator: wrong address'],
  [{ type: 'VersionMoved', run, event_seq: 1, version: 3 }, 'commands', 'succeeded', 'moved to version 3'],
  [{ type: 'VersionMoveRefused', run, event_seq: 1, version: 3, detail: 'no such version' }, 'commands', 'failed', 'not moved to version 3: no such version'],
  [{ type: 'SignalAccepted', run, signal: 'approval', delivery: 'BUFFERED' }, 'signals', 'arrived', 'approval arrived, buffered'],
  [{ type: 'SignalConsumed', run, signal: 'approval', signal_seq: 1, step: 8 }, 'signals', 'succeeded', 'approval taken by step 8 decide'],
  [{ type: 'SignalNotConsumedAtEnd', run, event_seq: 1, signal: 'approval' }, 'signals', 'stopped', 'approval not taken before the end'],
  [{ type: 'DuplicateInboxItemDropped', run, item_kind: 'SIGNAL_ARRIVED' }, 'signals', 'other', 'second copy dropped: signal arrived'],
  [{ type: 'StepRecorded', run, event_seq: 1, step: 8, kind: 'QUEUED_TASK', state: 'FAILED' }, 'steps', 'failed', 'step 8 decide, queued task: failed'],
  [{ type: 'StepRecorded', run, event_seq: 1, step: 9, kind: 'SLEEP', state: 'STARTED' }, 'steps', 'started', 'step 9, sleep: started'],
  [{ type: 'ChildStepKeptRunning', run, event_seq: 1, step: 8, child: 'c' }, 'steps', 'other', 'step 8 decide: child run kept running'],
  [{ ...TURN, ended_how: 'SUSPENDED' }, 'turns', 'turn', 'turn on worker 3, 1 step: suspended'],
  [{ ...TURN, steps_recorded: 2, ended_how: 'WORKER_LOST' }, 'turns', 'failed', 'turn on worker 3, 2 steps: worker lost'],
];

describe('the words of an event', () => {
  it.each(CASES)('$type: %#', (event, lane, tone, text) => {
    expect(eventWords(event, new Map([[8, 'decide']]))).toEqual({ lane, tone, text });
  });
});
