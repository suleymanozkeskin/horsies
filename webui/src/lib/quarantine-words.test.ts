import { describe, expect, it } from 'vitest';

import { codeWords } from '@/lib/quarantine-words';
import type { CodeAtStep } from '@/types/api';

const call = (changes: Partial<Extract<CodeAtStep, { does: 'MAKES_CALL' }>>): CodeAtStep => ({
  does: 'MAKES_CALL',
  kind: 'QUEUED_TASK',
  name: null,
  version: null,
  stopped_steps: [],
  stopped_step_count: 0,
  ...changes,
});

describe('what the code does now', () => {
  it.each([
    ['a task', call({ name: 'check_sanctions' }), 'step', 'check_sanctions'],
    ['a child run', call({ kind: 'CHILD_WORKFLOW', name: 'shipping', version: 2 }), 'child', 'shipping v2'],
    ['a sleep', call({ kind: 'SLEEP' }), 'sleep', ''],
    ['a stop of one step', call({ kind: 'STOP_STEPS', stopped_steps: [3], stopped_step_count: 1 }), 'stop', 'step 3'],
    ['a stop of many steps', call({ kind: 'STOP_STEPS', stopped_steps: [3, 4], stopped_step_count: 9 }), 'stop', 'steps 3, 4 and 7 more'],
    ['a return', { does: 'RETURNED' }, 'no call', 'returned'],
    ['a call with no record', { does: 'LEFT_NO_RECORD', call: 'ctx.now' }, 'left no record', 'ctx.now'],
  ] as [string, CodeAtStep, string, string][])('names %s', (_name, code, kind, subject) => {
    expect(codeWords(code, 'JOURNAL_MISMATCH')).toEqual({ kind, subject });
  });

  it('says that the same call has another input', () => {
    expect(codeWords(call({ name: 'charge' }), 'STEP_INPUT_CHANGED')).toEqual({ kind: 'step, another input', subject: 'charge' });
  });
});
