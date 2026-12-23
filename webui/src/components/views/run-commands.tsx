// The operator commands of a workflow run.

import { useState, type ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { CommandButton, CommandField, Effect } from '@/components/views/command-button';
import { useMeta } from '@/hooks/use-meta';
import { statusLabel } from '@/lib/status-utils';
import { stepsAtEnd, type StepsAtEnd } from '@/lib/steps-at-end';
import { commandWorkflow, getStepTiming } from '@/services/api';
import type { WorkflowCommand, WorkflowDetail, WorkflowRun } from '@/types/api';

const REFRESH_KEYS = ['workflow', 'workflows', 'quarantines'] as const;

function Unblock({ run, quarantineId, enabled }: { run: WorkflowRun; quarantineId: number; enabled: boolean }): ReactNode {
  return (
    <CommandButton
      label="Unblock"
      hint="Lift this quarantine after its cause is fixed. The run goes on where it stood."
      enabled={enabled}
      isMain
      subject={run.workflow_name}
      title={`Unblock ${run.workflow_name}`}
      effects={
        <>
          <Effect is="goes_on">the quarantine is lifted</Effect>
          {run.state === 'QUARANTINED_WHILE_PAUSED' ? (
            <Effect is="waits">the run stays paused until you resume it</Effect>
          ) : run.state === 'QUARANTINED_WHILE_ENDING' ? (
            <Effect is="ends">the run goes on to its end</Effect>
          ) : (
            <Effect is="goes_on">the run goes on where it stood</Effect>
          )}
        </>
      }
      confirm="unblock the run"
      done="unblocked"
      send={request => commandWorkflow(run.workflow_run_id, { name: 'unblock', quarantine_id: quarantineId }, request)}
      refreshKeys={REFRESH_KEYS}
    />
  );
}

/** The version number in `text`. `null`: it is no whole number from 1 on. */
export const versionOf = (text: string): number | null => (/^[1-9]\d*$/.test(text.trim()) ? Number(text.trim()) : null);

function MoveToVersion({ run, enabled }: { run: WorkflowRun; enabled: boolean }): ReactNode {
  const [text, setText] = useState('');
  const target = versionOf(text);
  return (
    <CommandButton
      label="Move to version"
      hint={`The run goes on with the code of another version. It has version ${run.version} now.`}
      enabled={enabled}
      subject={run.workflow_name}
      title={`Move ${run.workflow_name} to a version`}
      effects={
        <>
          <Effect is="goes_on">the run keeps its record</Effect>
          <Effect is="goes_on">its next turn runs the code of the version</Effect>
        </>
      }
      field={{
        isFilled: target !== null,
        input: (
          <div className="flex items-end gap-2">
            <span className="flex flex-col gap-1">
              <span className="text-xs text-muted-foreground">from</span>
              <span className="flex h-9 items-center px-3 font-mono text-sm">{run.version}</span>
            </span>
            <span className="flex h-9 items-center" aria-hidden>
              →
            </span>
            <span className="w-28">
              <CommandField label="version">
                {(id, className) => (
                  <input id={id} className={className} inputMode="numeric" value={text} onChange={event => setText(event.target.value)} autoFocus />
                )}
              </CommandField>
            </span>
          </div>
        ),
      }}
      confirm="move the run"
      done={target === null ? 'moved' : `moved to version ${target}`}
      send={request =>
        target === null
          ? Promise.reject(new Error('the version is no whole number from 1 on'))
          : commandWorkflow(run.workflow_run_id, { name: 'move_to_version', version: target }, request)
      }
      refreshKeys={REFRESH_KEYS}
    />
  );
}

function StepEffects({ steps }: { steps: StepsAtEnd }): ReactNode {
  if (steps.kind === 'NOT_COUNTED') {
    return (
      <>
        <Effect is="finishes">running steps finish</Effect>
        <Effect is="stops">waiting steps stop</Effect>
      </>
    );
  }
  const { finishing, stopping, children } = steps;
  return (
    <>
      {finishing > 0 && (
        <Effect is="finishes">
          <b>{finishing}</b> running {finishing === 1 ? 'step finishes' : 'steps finish'}
        </Effect>
      )}
      {stopping > 0 && (
        <Effect is="stops">
          <b>{stopping}</b> waiting {stopping === 1 ? 'step stops' : 'steps stop'}
        </Effect>
      )}
      {children > 0 && (
        <Effect is="waits">
          <b>{children}</b> child {children === 1 ? 'run ends or goes on, as its start says' : 'runs end or go on, as their starts say'}
        </Effect>
      )}
    </>
  );
}

/** What a cancel or a fail does. It reads the attempts that the timeline
 * reads too, so an open timeline needs no request more. */
function EndEffects({ detail, end }: { detail: WorkflowDetail; end: 'cancelled' | 'failed' }): ReactNode {
  const { run, steps, steps_truncated } = detail;
  const runId = run.workflow_run_id;
  const timing = useQuery({ queryKey: ['workflow-timing', runId], queryFn: () => getStepTiming(runId) });
  return (
    <>
      <StepEffects steps={stepsAtEnd(steps, steps_truncated, timing.data)} />
      {run.state === 'QUARANTINED_WHILE_ENDING' && <Effect is="goes_on">the quarantine is lifted</Effect>}
      {run.intended_end === null ? (
        <Effect is="ends">the run ends as {end}, and cannot go on</Effect>
      ) : (
        <Effect is="ends">the run keeps its end: {statusLabel(run.intended_end)}</Effect>
      )}
    </>
  );
}

function PauseOrResume({ run, allowed }: { run: WorkflowRun; allowed: (command: WorkflowCommand) => boolean }): ReactNode {
  const { workflow_run_id: id, workflow_name: name } = run;
  return (
    <>
      <CommandButton
        label="Pause"
        hint="Nothing new starts; running work finishes."
        enabled={allowed('PAUSE')}
        subject={name}
        title={`Pause ${name}`}
        effects={
          <>
            <Effect is="finishes">running steps finish</Effect>
            <Effect is="waits">nothing new starts until you resume it, in its child runs too</Effect>
          </>
        }
        confirm="pause the run"
        done="paused"
        send={request => commandWorkflow(id, { name: 'pause' }, request)}
        refreshKeys={REFRESH_KEYS}
      />
      <CommandButton
        label="Resume"
        hint="Resume a paused run."
        enabled={allowed('RESUME')}
        subject={name}
        title={`Resume ${name}`}
        effects={
          run.state === 'QUARANTINED_WHILE_PAUSED' ? (
            <Effect is="waits">the pause ends; the run stays quarantined until you unblock it</Effect>
          ) : (
            <Effect is="goes_on">the run goes on where it stood</Effect>
          )
        }
        confirm="resume the run"
        done="resumed"
        send={request => commandWorkflow(id, { name: 'resume' }, request)}
        refreshKeys={REFRESH_KEYS}
      />
    </>
  );
}

/** The commands that the state of the run allows, while the viewer can act. */
export function RunCommands({ detail }: { detail: WorkflowDetail }): ReactNode {
  const { meta } = useMeta();
  const { run } = detail;
  const canAct = meta?.actions === 'ENABLED' && meta.can_act;
  const allowed = (command: WorkflowCommand): boolean => canAct && run.allowed_commands.includes(command);
  const { workflow_run_id: id, workflow_name: name } = run;
  return (
    <>
      {run.quarantine_id !== null && <Unblock run={run} quarantineId={run.quarantine_id} enabled={allowed('UNBLOCK')} />}
      <MoveToVersion run={run} enabled={allowed('MOVE_TO_VERSION')} />
      <PauseOrResume run={run} allowed={allowed} />
      <CommandButton
        label="Cancel"
        hint="End the run as cancelled. Steps that wait are stopped; running steps finish."
        enabled={allowed('CANCEL')}
        isFinal
        subject={name}
        title={`Cancel ${name}`}
        effects={<EndEffects detail={detail} end="cancelled" />}
        confirm="cancel the run"
        done="cancelled"
        send={request => commandWorkflow(id, { name: 'cancel', running_steps: 'WAITING_OR_CLAIMED_ONLY' }, request)}
        refreshKeys={REFRESH_KEYS}
      />
      <CommandButton
        label="Fail"
        hint="End the run as failed. Steps that wait are stopped; running steps finish."
        enabled={allowed('FAIL')}
        isFinal
        subject={name}
        title={`Fail ${name}`}
        effects={<EndEffects detail={detail} end="failed" />}
        confirm="fail the run"
        done="failed"
        send={request => commandWorkflow(id, { name: 'fail', running_steps: 'WAITING_OR_CLAIMED_ONLY' }, request)}
        refreshKeys={REFRESH_KEYS}
      />
    </>
  );
}
