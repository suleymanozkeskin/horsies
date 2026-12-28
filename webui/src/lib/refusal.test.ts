// The reader of refusals, on the bodies that the core writes (`test/server-views.ts`).

import { describe, expect, it } from 'vitest';

import { refusalOf, refusalText } from '@/lib/refusal';
import { queryValueRefusal, refusal } from '@/test/server-views';
import { API_CODES } from '@/types/server-codes';

describe('the refusal of a web route', () => {
  it('names the parameter, the refused value and the accepted ones', () => {
    expect(refusalOf(queryValueRefusal)).toEqual(queryValueRefusal);
    expect(refusalText(queryValueRefusal)).toBe('owner does not take "LOST". It takes CODE, DATA.');
  });

  it('has its code and its detail for every other code', () => {
    for (const code of API_CODES.filter(each => each !== 'QUERY_VALUE_NOT_ACCEPTED')) {
      const read = refusalOf({ code, detail: 'why' });
      expect(read).toEqual({ code, detail: 'why' });
      expect(refusalText(read!)).toBe(`${code}: why`);
    }
    expect(refusalOf(refusal)).toEqual(refusal);
  });

  it('is none for a body of another server, and for a refused value with no accepted ones', () => {
    for (const body of [null, 'down', { detail: 'bad gateway' }, { code: 'NOT_OF_PERENNIAL', detail: 'x' }, { ...queryValueRefusal, accepted: undefined }]) {
      expect(refusalOf(body)).toBeNull();
    }
  });
});
