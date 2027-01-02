// What became of an operator command, from the answer of the server or from
// the error that came in its place.

import { ApiError } from '@/lib/http';
import { refusalText } from '@/lib/refusal';
import type { CommandAnswer, Instant } from '@/types/api';

export type CommandResult =
  /** The server did it, now or for an earlier copy of the same command. */
  | { kind: 'DONE'; at: Instant | null }
  /** The target had this state before the command. */
  | { kind: 'HAD_IT_ALREADY' }
  /** The first command of a pair is done, the second one is refused. */
  | { kind: 'PARTLY_DONE'; done: string; why: string }
  /** The server did not do it. */
  | { kind: 'REFUSED'; why: string }
  /** The server cannot say whether it did it, and a repeat gets the same answer. */
  | { kind: 'OUTCOME_UNKNOWN'; why: string }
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
const CAN_HAVE_COMMITTED: ReadonlySet<string> = new Set(['LOST_REPLY', 'READ_FAILED', 'UNEXPECTED_REFUSAL']);

const FIRST_SERVER_ERROR = 500;

/** An error with no code of this server is of a proxy before it: with a 5xx
 * status the server behind it can have done the command. */
const isLost = ({ code, status }: ApiError): boolean =>
  code === null ? status >= FIRST_SERVER_ERROR : CAN_HAVE_COMMITTED.has(code);

const whyOf = ({ detail, code, status }: ApiError): string => detail ?? code ?? `HTTP ${status}`;

/** The server did `done`, and refused the command after it with `refusal`. */
export class SecondCommandRefused extends Error {
  constructor(
    readonly done: string,
    readonly refusal: ApiError
  ) {
    super(`${done}: ${refusal.message}`);
    this.name = 'SecondCommandRefused';
  }
}

/** Sends `second` after `first`. A lost answer of either one stays a lost
 * answer: a repeat of the pair sends both again, each with its own id. */
export async function sendPair(first: () => Promise<CommandAnswer>, done: string, second: () => Promise<CommandAnswer>): Promise<CommandAnswer> {
  await first();
  try {
    return await second();
  } catch (error) {
    throw error instanceof ApiError && !isLost(error) ? new SecondCommandRefused(done, error) : error;
  }
}

export function resultOfError(error: unknown): CommandResult {
  if (error instanceof SecondCommandRefused) {
    return { kind: 'PARTLY_DONE', done: error.done, why: whyOf(error.refusal) };
  }
  if (!(error instanceof ApiError)) {
    return { kind: 'ANSWER_LOST', why: 'no answer came back' };
  }
  if (error.refusal?.code === 'OUTCOME_UNKNOWABLE') {
    return { kind: 'OUTCOME_UNKNOWN', why: refusalText(error.refusal) };
  }
  const why = whyOf(error);
  return isLost(error) ? { kind: 'ANSWER_LOST', why } : { kind: 'REFUSED', why };
}
