import type { Meta } from '@/types/api';

export const NO_SCHEMA_MESSAGE =
  'This database holds no Perennial schema. Start a Perennial app or worker to install it; the web handler never writes to the database.';

export const LEDGER_EMPTY_MESSAGE =
  'The database schema holds no version row, so it is not the chain of this build. Reads are refused.';

/** What the shell does for the schema verdict of `/api/meta`. */
export type ShellGate = 'open' | 'absent' | 'ledger-empty' | 'newer' | 'older';

export function shellGate(meta: Meta): ShellGate {
  switch (meta.schema.state) {
    case 'MATCH':
      return 'open';
    case 'ABSENT':
      return 'absent';
    case 'LEDGER_EMPTY':
      return 'ledger-empty';
    case 'NEWER':
      return 'newer';
    case 'OLDER':
      return 'older';
  }
}

/** The versions of a schema that is newer or older than this build, in words. */
export function versionMessage(meta: Meta): string {
  const found = meta.schema.version === null ? 'no version' : `v${meta.schema.version}`;
  return `The database schema is ${found}; this build expects v${meta.schema.expected_version}. Reads are refused until the versions match.`;
}
