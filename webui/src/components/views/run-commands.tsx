// The operator commands of a workflow run.

import { useState, type ReactNode } from 'react';

import { CommandButton } from '@/components/views/command-button';
import { useMeta } from '@/hooks/use-meta';
import { commandWorkflow } from '@/services/api';
import type { WorkflowCommand, WorkflowRun } from '@/types/api';

const REFRESH_KEYS = ['workflow', 'workflows', 'quarantines'] as const;

function Unblock({ runId, quarantineId, enabled }: { runId: string; quarantineId: number; enabled: boolean }): ReactNode {
  return (
    <CommandButton
      label="Unblock"
      hint="Lift this quarantine after its cause is fixed. The run goes on where it stood."
      enabled={enabled}
      isMain
      send={reason => commandWorkflow(runId, { name: 'unblock', quarantine_id: quarantineId }, reason)}
      refreshKeys={REFRESH_KEYS}
    />
  );
}

/** The version number in `text`. `null`: it is no whole number from 1 on. */
export const versionOf = (text: string): number | null => (/^[1-9]\d*$/.test(text.trim()) ? Number(text.trim()) : null);

function MoveToVersion({ runId, version, enabled }: { runId: string; version: number; enabled: boolean }): ReactNode {
  const [text, setText] = useState('');
  const target = versionOf(text);
  return (
    <CommandButton
      label="Move to version"
      hint={`The run goes on with the code of another version. It has version ${version} now.`}
      enabled={enabled}
      field={{
        isFilled: target !== null,
        input: (
          <input
            aria-label="Version"
            inputMode="numeric"
            value={text}
            onChange={event => setText(event.target.value)}
            placeholder="version"
            className="w-20 rounded-md border border-input bg-glass-field px-2 py-1 text-sm"
          />
        ),
      }}
      send={reason =>
        target === null
          ? Promise.reject(new Error('the version is no whole number from 1 on'))
          : commandWorkflow(runId, { name: 'move_to_version', version: target }, reason)
      }
      refreshKeys={REFRESH_KEYS}
    />
  );
}

/** The commands that the state of the run allows, while the viewer can act. */
export function RunCommands({ run }: { run: WorkflowRun }): ReactNode {
  const { meta } = useMeta();
  const canAct = meta?.actions === 'ENABLED' && meta.can_act;
  const allowed = (command: WorkflowCommand): boolean => canAct && run.allowed_commands.includes(command);
  const id = run.workflow_run_id;
  return (
    <>
      {run.quarantine_id !== null && <Unblock runId={id} quarantineId={run.quarantine_id} enabled={allowed('UNBLOCK')} />}
      <MoveToVersion runId={id} version={run.version} enabled={allowed('MOVE_TO_VERSION')} />
      <CommandButton
        label="Pause"
        hint="Nothing new starts; running work finishes."
        enabled={allowed('PAUSE')}
        send={reason => commandWorkflow(id, { name: 'pause' }, reason)}
        refreshKeys={REFRESH_KEYS}
      />
      <CommandButton
        label="Resume"
        hint="Resume a paused or quarantined run."
        enabled={allowed('RESUME')}
        send={reason => commandWorkflow(id, { name: 'resume' }, reason)}
        refreshKeys={REFRESH_KEYS}
      />
      <CommandButton
        label="Cancel"
        hint="End the run as cancelled. Steps that wait are stopped; running steps finish."
        enabled={allowed('CANCEL')}
        send={reason => commandWorkflow(id, { name: 'cancel', running_steps: 'WAITING_OR_CLAIMED_ONLY' }, reason)}
        refreshKeys={REFRESH_KEYS}
      />
      <CommandButton
        label="Fail"
        hint="End the run as failed. Steps that wait are stopped; running steps finish."
        enabled={allowed('FAIL')}
        send={reason => commandWorkflow(id, { name: 'fail', running_steps: 'WAITING_OR_CLAIMED_ONLY' }, reason)}
        refreshKeys={REFRESH_KEYS}
      />
    </>
  );
}
