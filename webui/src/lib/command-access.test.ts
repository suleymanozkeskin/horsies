import { describe, expect, it } from 'vitest';

import { commandAccess, NOT_OFFERED, whenAlone, whenTaken, type CommandAccess } from '@/lib/command-access';
import { meta } from '@/test/fixtures';

const why = (access: CommandAccess): string => (access.kind === 'REFUSED' ? access.why : access.kind);

describe('whether a command can be sent', () => {
  it('offers nothing before the page knows the access', () => {
    expect(commandAccess(undefined)).toEqual(NOT_OFFERED);
  });

  it('allows a viewer who can act', () => {
    expect(commandAccess(meta)).toEqual({ kind: 'ALLOWED' });
  });

  it('names the access of the viewer, the switch of the deployment and the schema', () => {
    expect(why(commandAccess({ ...meta, can_act: false }))).toContain('view only');
    const off = { ...meta, actions: 'DISABLED', can_act: false } as const;
    expect(why(commandAccess({ ...off, actions_disabled_reason: 'DEPLOYMENT_SWITCH' }))).toContain('off in this deployment');
    expect(why(commandAccess({ ...off, actions_disabled_reason: 'SCHEMA_INCOMPATIBLE' }))).toContain('schema of the database');
  });

  it('offers no command that the subject does not take, and sends the reader of a step to its workflow run', () => {
    expect(whenTaken(false, { kind: 'ALLOWED' })).toEqual(NOT_OFFERED);
    expect(whenTaken(true, { kind: 'ALLOWED' })).toEqual({ kind: 'ALLOWED' });
    expect(whenAlone(true, { kind: 'ALLOWED' })).toEqual({ kind: 'ALLOWED' });
    expect(why(whenAlone(false, { kind: 'ALLOWED' }))).toContain('cancel its workflow run');
  });
});
