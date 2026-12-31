// Whether a command can be sent, and why not. A command that the state of its
// subject does not take has no button. A command that the viewer or the
// deployment may not send has a button that says why.

import { assertNever } from '@/lib/exhaustive';
import type { Meta } from '@/types/api';

export type CommandAccess =
  | { kind: 'ALLOWED' }
  /** The subject takes no such command now, or the page does not know the access yet. */
  | { kind: 'NOT_OFFERED' }
  | { kind: 'REFUSED'; why: string };

export const NOT_OFFERED: CommandAccess = { kind: 'NOT_OFFERED' };

/** What the deployment and the access of the viewer say of every command. Pure. */
export function commandAccess(meta: Meta | undefined): CommandAccess {
  if (meta === undefined) {
    return NOT_OFFERED;
  }
  if (meta.actions_disabled_reason !== null) {
    return { kind: 'REFUSED', why: offWords(meta.actions_disabled_reason) };
  }
  return meta.can_act ? { kind: 'ALLOWED' } : { kind: 'REFUSED', why: 'Your access is view only. The access rule of the app gives VIEW_AND_COMMAND to a viewer who can send commands.' };
}

function offWords(reason: NonNullable<Meta['actions_disabled_reason']>): string {
  switch (reason) {
    case 'DEPLOYMENT_SWITCH':
      return 'Commands are off in this deployment: the app makes the web UI with allow_commands off.';
    case 'SCHEMA_INCOMPATIBLE':
      return 'Commands are off: the schema of the database is not the one of this build.';
    default:
      return assertNever(reason, 'the reason of disabled commands');
  }
}

/** `access` for a subject that takes the command now, else no button. Pure. */
export const whenTaken = (isTaken: boolean, access: CommandAccess): CommandAccess => (isTaken ? access : NOT_OFFERED);

/** `access` for a run that is no step. A step takes no cancel of its own. Pure. */
export const whenAlone = (isAlone: boolean, access: CommandAccess): CommandAccess =>
  isAlone ? access : { kind: 'REFUSED', why: 'This run is a step of a workflow run. A step is not cancelled alone: cancel its workflow run.' };
