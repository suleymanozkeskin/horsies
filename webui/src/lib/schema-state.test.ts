import { describe, expect, it } from 'vitest';

import { shellGate, versionMessage } from '@/lib/schema-state';
import { meta } from '@/test/fixtures';
import type { SchemaState } from '@/types/api';

const withState = (state: SchemaState, version: number | null = 1) => ({
  ...meta,
  schema: { state, version, expected_version: 1 },
});

describe('the shell gate', () => {
  it('opens only for a matching schema, and every other state has its own gate', () => {
    expect(shellGate(withState('MATCH'))).toBe('open');
    expect(shellGate(withState('ABSENT', null))).toBe('absent');
    expect(shellGate(withState('LEDGER_EMPTY', null))).toBe('ledger-empty');
    expect(shellGate(withState('NEWER', 2))).toBe('newer');
    expect(shellGate(withState('OLDER', 0))).toBe('older');
  });

  it('names both versions of a schema that differs', () => {
    expect(versionMessage(withState('NEWER', 2))).toContain('v2');
    expect(versionMessage(withState('NEWER', 2))).toContain('v1');
  });
});
