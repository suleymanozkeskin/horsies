// What became of an operator command, from the answer of the server or from
// the error that came in its place.

import { ApiError } from '@/lib/http';
import type { CommandAnswer, Instant } from '@/types/api';

export type CommandResult =
  /** The server did it, now or for an earlier copy of the same command. */
  | { kind: 'DONE'; at: Instant | null }
  /** The target had this state before the command. */
  | { kind: 'HAD_IT_ALREADY' }
  /** The server did not do it. */
  | { kind: 'REFUSED'; why: string }
  /** No answer says whether the server did it. */
  | { kind: 'ANSWER_LOST'; why: string };

export function resultOfAnswer({ outcome, at }: CommandAnswer): CommandResult {
  switch (outcome) {
    case 'APPLIED':
    case 'ALREADY_APPLIED':
      return { kind: 'DONE', at };
    case 'ALREADY_IN_TARGET_STATE':
      return { kind: 'HAD_IT_ALREADY' };
  }
}

/** The codes of a call that can have committed before it failed. */
const CAN_HAVE_COMMITTED: ReadonlySet<string> = new Set(['OUTCOME_UNKNOWN', 'READ_FAILED', 'UNEXPECTED_REFUSAL']);

const FIRST_SERVER_ERROR = 500;

/** An error with no code of this server is of a proxy before it: with a 5xx
 * status the server behind it can have done the command. */
const isLost = ({ code, status }: ApiError): boolean =>
  code === null ? status >= FIRST_SERVER_ERROR : CAN_HAVE_COMMITTED.has(code);

export function resultOfError(error: unknown): CommandResult {
  if (!(error instanceof ApiError)) {
    return { kind: 'ANSWER_LOST', why: 'no answer came back' };
  }
  const why = error.detail ?? error.code ?? `HTTP ${error.status}`;
  return isLost(error) ? { kind: 'ANSWER_LOST', why } : { kind: 'REFUSED', why };
}
