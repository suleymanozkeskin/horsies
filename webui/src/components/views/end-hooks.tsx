// The end hooks of a workflow run: what each one starts at the end of the run,
// and what it did.

import type { ReactNode } from 'react';

import { Button } from '@/components/ui/button';
import { Hint } from '@/components/ui/hint';
import { Drawing } from '@/components/views/marks';
import type { RunToOpen } from '@/components/views/run-trail';
import { markStyle, shortIdText, type KeyItem } from '@/components/views/shared';
import type { EndHook, HookNotStartedCause } from '@/types/api';

const OUTCOMES = ['starts_at_the_end', 'started', 'not_started', 'not_recorded'] as const;

const HOOK_MARKS: Record<EndHook['outcome']['kind'], KeyItem> = {
  starts_at_the_end: {
    label: 'starts at the end',
    color: 'var(--muted-foreground)',
    style: 'outline',
    hint: 'The run has not ended. The hook starts its run in the same transaction as the end.',
  },
  started: { label: 'started', color: 'var(--success)', hint: 'The hook started its run at the end of this run.' },
  not_started: {
    label: 'not started',
    color: 'var(--warning)',
    hint: 'The hook started no run. The end of this run did not wait for it.',
  },
  not_recorded: {
    label: 'no record',
    color: 'var(--muted-foreground)',
    style: 'hatched',
    hint: 'The run ended, and no record says what the hook did.',
  },
};

/** Why a hook started no run, in words. */
const CAUSE_TEXT: Record<HookNotStartedCause, string> = {
  DEPTH_LIMIT_REACHED: 'the run tree has its greatest depth',
  RUN_LIMIT_FULL: 'every place of its run limit was held',
  TARGET_IS_NOT_A_QUEUED_TASK: 'a later deploy made the task a database step task',
};

function Outcome({ hook, onOpen }: { hook: EndHook; onOpen: (run: RunToOpen) => void }): ReactNode {
  const { outcome } = hook;
  switch (outcome.kind) {
    case 'starts_at_the_end':
      return 'starts at the end';
    case 'started': {
      const run: RunToOpen = { kind: hook.run_kind, runId: outcome.run_id, label: hook.target_name };
      return (
        <Button variant="outline" size="sm" className="h-6 px-2 text-xs" onClick={() => onOpen(run)}>
          Open its run {shortIdText(outcome.run_id)}
        </Button>
      );
    }
    case 'not_started':
      return `not started: ${CAUSE_TEXT[outcome.cause]}`;
    case 'not_recorded':
      return 'no record';
  }
}

export function EndHooks({ hooks, onOpen }: { hooks: EndHook[]; onOpen: (run: RunToOpen) => void }): ReactNode {
  const present = new Set(hooks.map(hook => hook.outcome.kind));
  return (
    <Drawing legend={OUTCOMES.filter(kind => present.has(kind)).map(kind => HOOK_MARKS[kind])}>
      <ol className="flex flex-col gap-1 text-sm" aria-label="End hooks">
        {hooks.map(hook => (
          <li key={hook.hook_index} className="flex flex-wrap items-center gap-2" data-hook={hook.hook_index}>
            <Hint text={HOOK_MARKS[hook.outcome.kind].hint}>
              <span
                className="block size-3 rounded-sm"
                style={markStyle(HOOK_MARKS[hook.outcome.kind])}
                data-outcome={hook.outcome.kind}
              />
            </Hint>
            <span className="font-mono text-xs">
              {hook.target_name}
              {hook.workflow_version !== null && ` v${hook.workflow_version}`}
            </span>
            <span className="text-xs text-muted-foreground">
              <Outcome hook={hook} onOpen={onOpen} />
            </span>
          </li>
        ))}
      </ol>
    </Drawing>
  );
}
