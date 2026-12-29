import { kindWords } from '@/lib/run-timeline';
import type { CodeAtStep, QuarantineReason } from '@/types/api';

/** Why a run is quarantined, in words. */
export const QUARANTINE_WORDS: Record<QuarantineReason, string> = {
  WORKFLOW_CODE_RAISED: 'the code raised an error',
  JOURNAL_MISMATCH: 'the code differs from the record',
  STEP_INPUT_CHANGED: 'the input of a step changed',
  WAKE_UP_CRASH_LIMIT_REACHED: 'the count of failed turns reached the crash limit',
  STEP_NOT_IN_DEFINITIONS: 'the target of a step is not registered',
  SENT_RUN_NOT_IN_DEFINITIONS: 'the target of a sent run is not registered',
  OBSERVED_RUN_NOT_IN_DEFINITIONS: 'the target of a watched run is not registered',
  SEGMENT_FULL: 'the segment is full',
  RECORD_UNREADABLE: 'the record cannot be read',
  GRAPH_BUILD_REFUSED: 'the graph was refused',
  WAKE_UP_END_NOT_RECORDED: 'the end of a turn was not recorded',
  END_HOOK_TARGET_NOT_IN_DEFINITIONS: 'the target of an end hook is not registered',
  NEW_SEGMENT_VERSION_NOT_REGISTERED: 'the version of the new segment is not registered',
  DURABLE_SUSPEND_SWALLOWED: 'the code caught the exception that suspends it',
  STEP_START_DEPLOYMENT_PROBLEM: 'the deployment cannot start a step',
  DATABASE_STATEMENT_REFUSED: 'the database refused a statement',
  NEW_SEGMENT_DROPS_BUFFERED_SIGNAL: 'the version of the new segment does not accept a waiting signal',
  NEW_SEGMENT_CHANGES_RUN_LIMIT: 'the version of the new segment has another run limit',
  RETURN_TYPE_MISMATCH: 'the function returned a value of another type',
  RETURN_NOT_A_TASK_RESULT: 'the function returned no result',
  RETURN_VALUE_NOT_STORABLE: 'the returned value cannot be stored',
  RETURN_TEXT_NOT_JSON: 'the text of the returned value is no JSON',
  RESULT_DOES_NOT_READ_BACK: 'the result reads back as another value',
  RESULT_REFUSED_BY_VALUE_CODEC: 'the value codec failed on the last value',
};

/** What the code does now at a step, as the two lines of a card. */
export interface CodeWords {
  kind: string;
  subject: string;
}

function callSubject({ name, version, stopped_steps, stopped_step_count }: Extract<CodeAtStep, { does: 'MAKES_CALL' }>): string {
  if (name !== null) {
    return version === null ? name : `${name} v${version}`;
  }
  if (stopped_step_count === 0) {
    return '';
  }
  const more = stopped_step_count - stopped_steps.length;
  return `${stopped_step_count === 1 ? 'step' : 'steps'} ${stopped_steps.join(', ')}${more > 0 ? ` and ${more} more` : ''}`;
}

export function codeWords(code: CodeAtStep, reason: QuarantineReason): CodeWords {
  switch (code.does) {
    case 'MAKES_CALL': {
      const kind = kindWords(code.kind);
      return { kind: reason === 'STEP_INPUT_CHANGED' ? `${kind}, another input` : kind, subject: callSubject(code) };
    }
    case 'RETURNED':
      return { kind: 'no call', subject: 'returned' };
    case 'LEFT_NO_RECORD':
      return { kind: 'left no record', subject: code.call };
  }
}
