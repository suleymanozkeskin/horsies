import type { Meta } from '@/types/api';

export const NO_SCHEMA_MESSAGE =
  'This database holds no horsies schema. Start a horsies app or worker to install it; the web handler never writes to the database.';

export const SCHEMA_UNREACHABLE_MESSAGE =
  'The database did not answer. The page asks again on each request, so it recovers when the database returns.';

/** What the shell does for the schema verdict of `/api/meta`. */
export type ShellGate = 'open' | 'mismatch' | 'absent' | 'unknown';

export function shellGate(meta: Meta): ShellGate {
  switch (meta.schema.state) {
    case 'MATCH':
      return 'open';
    case 'MISMATCH':
      return 'mismatch';
    case 'ABSENT':
      return 'absent';
    case 'UNKNOWN':
      return 'unknown';
  }
}

export function mismatchMessage(meta: Meta): string {
  const found = meta.schema.version === null ? 'no version' : `v${meta.schema.version}`;
  return `The database schema is ${found}; this build expects v${meta.schema.expected_version}. Reads are refused until the versions match.`;
}
