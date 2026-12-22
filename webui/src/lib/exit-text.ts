import type { ChildExitKind } from '@/types/api';

/** How a child process ended: `signal 9`, `exit code 1`, `exit not seen`. */
export function exitText(kind: ChildExitKind, value: number | null): string {
  const code = value === null ? '' : ` ${value}`;
  switch (kind) {
    case 'OS_SIGNAL':
      return `signal${code}`;
    case 'CORE_STOPPED':
      return `core stopped, exit code${code}`;
    case 'EXIT_CODE':
      return `exit code${code}`;
    case 'PROTOCOL_VIOLATION':
      return 'protocol violation';
    case 'NOT_SEEN':
      return 'exit not seen';
  }
}
