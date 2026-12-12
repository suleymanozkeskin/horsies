import { describe, expect, it } from 'vitest';

import { mismatchMessage, shellGate } from '@/lib/schema-state';
import { meta } from '@/test/fixtures';
import type { SchemaState } from '@/types/api';

const withState = (state: SchemaState, version: number | null = 1) => ({
  ...meta,
  schema: { state, version, expected_version: 1 },
});

describe('the shell gate', () => {
  it('opens only for a matching schema', () => {
    expect(shellGate(withState('MATCH'))).toBe('open');
    expect(shellGate(withState('MISMATCH', 2))).toBe('mismatch');
    expect(shellGate(withState('ABSENT', null))).toBe('absent');
    expect(shellGate(withState('UNKNOWN', null))).toBe('unknown');
  });

  it('names both versions of a mismatch', () => {
    expect(mismatchMessage(withState('MISMATCH', 2))).toContain('v2');
    expect(mismatchMessage(withState('MISMATCH', 2))).toContain('v1');
    expect(mismatchMessage(withState('MISMATCH', null))).toContain('no version');
  });
});
