import { describe, expect, it, vi } from 'vitest';

import { resultOfAnswer, resultOfError, sendPair } from '@/lib/command-result';
import { ApiError, NetworkError } from '@/lib/http';

const at = '2026-12-23T10:00:00Z';

describe('what became of a command', () => {
  it.each([
    ['APPLIED', { kind: 'DONE', at }],
    ['ALREADY_APPLIED', { kind: 'DONE', at }],
    ['ALREADY_IN_TARGET_STATE', { kind: 'HAD_IT_ALREADY' }],
  ] as const)('reads the outcome %s', (outcome, result) => {
    expect(resultOfAnswer({ command_id: 'c', outcome, at })).toEqual(result);
  });

  it('is refused for a code that says that nothing was done', () => {
    const error = new ApiError({ status: 409, code: 'RUN_ALREADY_ENDED', detail: 'the run ended as COMPLETED' });
    expect(resultOfError(error)).toEqual({ kind: 'REFUSED', why: 'the run ended as COMPLETED' });
    const down = new ApiError({ status: 503, code: 'DATABASE_UNAVAILABLE', detail: null });
    expect(resultOfError(down)).toEqual({ kind: 'REFUSED', why: 'DATABASE_UNAVAILABLE' });
  });

  it.each([
    ['a lost commit reply', new ApiError({ status: 503, code: 'OUTCOME_UNKNOWN', detail: 'the reply was lost' }), 'the reply was lost'],
    ['a proxy that gave up', new ApiError({ status: 504, code: null, detail: null }), 'HTTP 504'],
    ['a request with no answer', new NetworkError(new TypeError('failed')), 'no answer came back'],
  ])('is lost for %s', (_name, error, why) => {
    expect(resultOfError(error)).toEqual({ kind: 'ANSWER_LOST', why });
  });

  it('is refused by a proxy that did not pass the request on', () => {
    expect(resultOfError(new ApiError({ status: 403, code: null, detail: null }))).toEqual({ kind: 'REFUSED', why: 'HTTP 403' });
  });
});

describe('two commands in a row', () => {
  const answer = { command_id: 'c', outcome: 'APPLIED', at } as const;
  const refusal = new ApiError({ status: 409, code: 'QUARANTINE_NOT_CURRENT', detail: 'another quarantine' });
  const lost = new NetworkError(new TypeError('failed'));

  it('gives the answer of the second one', async () => {
    await expect(sendPair(() => Promise.resolve(answer), 'moved', () => Promise.resolve(answer))).resolves.toBe(answer);
  });

  it('sends no second one after a refused first one', async () => {
    const second = vi.fn();
    const error: unknown = await sendPair(() => Promise.reject(refusal), 'moved', second).catch((caught: unknown) => caught);
    expect(resultOfError(error)).toEqual({ kind: 'REFUSED', why: 'another quarantine' });
    expect(second).not.toHaveBeenCalled();
  });

  it('says what is done when the second one is refused, and stays lost when its answer is lost', async () => {
    const after = (error: Error) => sendPair(() => Promise.resolve(answer), 'moved', () => Promise.reject(error)).catch((caught: unknown) => resultOfError(caught));
    expect(await after(refusal)).toEqual({ kind: 'PARTLY_DONE', done: 'moved', why: 'another quarantine' });
    expect(await after(lost)).toEqual({ kind: 'ANSWER_LOST', why: 'no answer came back' });
  });
});
