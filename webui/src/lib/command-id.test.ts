import { describe, expect, it } from 'vitest';

import { newCommandId, pairedCommandId, uuid7 } from '@/lib/command-id';

const UUID7 = /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

describe('the id of a command', () => {
  it('has the time, the version and the variant of a UUIDv7', () => {
    // The example of RFC 9562, appendix A.6.
    const random = new Uint8Array([0x0c, 0xc3, 0x18, 0xc4, 0xdc, 0x0c, 0x0c, 0x07, 0x39, 0x8f]);
    expect(uuid7(0x017f22e279b0, random)).toBe('017f22e2-79b0-7cc3-98c4-dc0c0c07398f');
  });

  it('keeps its form with only ones and only zeros', () => {
    expect(uuid7(0, new Uint8Array(10))).toBe('00000000-0000-7000-8000-000000000000');
    expect(uuid7(2 ** 48 - 1, new Uint8Array(10).fill(255))).toMatch(UUID7);
  });

  it('is another one each time', () => {
    const ids = new Set(Array.from({ length: 100 }, newCommandId));
    expect(ids.size).toBe(100);
    for (const id of ids) {
      expect(id).toMatch(UUID7);
    }
  });

  it('has one fixed partner, which is another valid id', () => {
    expect(pairedCommandId('017f22e2-79b0-7cc3-98c4-dc0c0c07398f')).toBe('017f22e2-79b0-7cc3-98c4-dc0c0c07398e');
    expect(pairedCommandId('00000000-0000-7000-8000-000000000000')).toMatch(UUID7);
  });

  it('refuses another number of random bytes', () => {
    expect(() => uuid7(0, new Uint8Array(9))).toThrow('10 random bytes');
  });
});
