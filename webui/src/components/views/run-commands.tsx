// The operator commands of a workflow run.

import { useState, type ReactNode } from 'react';

import { useQuery } from '@tanstack/react-query';

import { CommandButton, CommandField, Effect } from '@/components/views/command-button';
import { ViewSwitch } from '@/components/views/view-switch';
import { useMeta } from '@/hooks/use-meta';
import { commandAccess, whenTaken, type CommandAccess } from '@/lib/command-access';
import { pairedCommandId } from '@/lib/command-id';
import { sendPair } from '@/lib/command-result';
import { statusLabel } from '@/lib/status-utils';
import { stepsAtEnd, type StepsAtEnd } from '@/lib/steps-at-end';
import { commandWorkflow, getStepTiming, type CommandRequest } from '@/services/api';
import type { CommandAnswer, WorkflowCommand, WorkflowDetail, WorkflowRun } from '@/types/api';

const REFRESH_KEYS = ['workflow', 'workflows', 'quarantines'] as const;

function Unblock({ run, quarantineId, access }: { run: WorkflowRun; quarantineId: number; access: CommandAccess }): ReactNode {
  return (
    <CommandButton
      label="Unblock"
      hint="Lift this quarantine after its cause is fixed. The run goes on where it stood."
      access={access}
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

const MOVES = ['move and unblock', 'move only'] as const;
type Move = (typeof MOVES)[number];

/** What the run does after the move, by its state and by the choice. */
function MoveEffects({ run, unblocks }: { run: WorkflowRun; unblocks: boolean }): ReactNode {
  const isHeld = run.state === 'QUARANTINED' || run.state === 'QUARANTINED_WHILE_PAUSED';
  const isPaused = run.state === 'PAUSED' || (run.state === 'QUARANTINED_WHILE_PAUSED' && unblocks);
  return (
    <>
      <Effect is="goes_on">its next turn replays the record with the code of the version</Effect>
      <Effect is="stops">where that code differs from the record, the run keeps version {run.version}</Effect>
      {isHeld && (unblocks ? <Effect is="goes_on">the quarantine is lifted</Effect> : <Effect is="waits">the run has no turn until you unblock it</Effect>)}
      {isPaused && <Effect is="waits">the run has no turn until you resume it</Effect>}
    </>
  );
}

function MoveToVersion({ run, access, canUnblock }: { run: WorkflowRun; access: CommandAccess; canUnblock: boolean }): ReactNode {
  const [text, setText] = useState('');
  const [move, setMove] = useState<Move>('move and unblock');
  const target = versionOf(text);
  const quarantineId = canUnblock ? run.quarantine_id : null;
  const unblocks = quarantineId !== null && move === 'move and unblock';
  const moved = target === null ? 'moved' : `moved to version ${target}`;
  const send = (request: CommandRequest): Promise<CommandAnswer> => {
    if (target === null) {
      return Promise.reject(new Error('the version is no whole number from 1 on'));
    }
    const id = run.workflow_run_id;
    const moveRun = () => commandWorkflow(id, { name: 'move_to_version', version: target }, request);
    if (!unblocks) {
      return moveRun();
    }
    // The move comes first: after an unblock, the next turn could still run the old code.
    const unblock = { ...request, command_id: pairedCommandId(request.command_id) };
    return sendPair(moveRun, `${moved}, not unblocked`, () => commandWorkflow(id, { name: 'unblock', quarantine_id: quarantineId }, unblock));
  };
  return (
    <CommandButton
      label="Move to version"
      hint={`The run goes on with the code of another version. It has version ${run.version} now.`}
      access={access}
      subject={run.workflow_name}
      title={`Move ${run.workflow_name} to a version`}
      effects={<MoveEffects run={run} unblocks={unblocks} />}
      field={{
        isFilled: target !== null,
        input: (
          <>
            {quarantineId !== null && (
              <div className="flex">
                <ViewSwitch label="What to do" views={MOVES} view={move} onView={setMove} />
              </div>
            )}
            <VersionField current={run.version} text={text} onText={setText} />
          </>
        ),
      }}
      confirm={quarantineId === null ? 'move the run' : unblocks ? 'move and unblock the run' : 'move the run only'}
      done={unblocks ? `${moved} and unblocked` : moved}
      send={send}
      refreshKeys={REFRESH_KEYS}
    />
  );
}

function VersionField({ current, text, onText }: { current: number; text: string; onText: (text: string) => void }): ReactNode {
  return (
    <div className="flex items-end gap-2">
      <span className="flex flex-col gap-1">
        <span className="text-xs text-muted-foreground">from</span>
        <span className="flex h-9 items-center px-3 font-mono text-sm">{current}</span>
      </span>
      <span className="flex h-9 items-center" aria-hidden>
        →
      </span>
      <span className="w-28">
        <CommandField label="version">
          {(id, className) => <input id={id} className={className} inputMode="numeric" value={text} onChange={event => onText(event.target.value)} autoFocus />}
        </CommandField>
      </span>
    </div>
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

function PauseOrResume({ run, accessOf }: { run: WorkflowRun; accessOf: (command: WorkflowCommand) => CommandAccess }): ReactNode {
  const { workflow_run_id: id, workflow_name: name } = run;
  return (
    <>
      <CommandButton
        label="Pause"
        hint="Nothing new starts; running work finishes."
        access={accessOf('PAUSE')}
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
        access={accessOf('RESUME')}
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
  const access = commandAccess(meta);
  const accessOf = (command: WorkflowCommand): CommandAccess => whenTaken(run.allowed_commands.includes(command), access);
  const { workflow_run_id: id, workflow_name: name } = run;
  return (
    <>
      {run.quarantine_id !== null && <Unblock run={run} quarantineId={run.quarantine_id} access={accessOf('UNBLOCK')} />}
      <MoveToVersion run={run} access={accessOf('MOVE_TO_VERSION')} canUnblock={accessOf('UNBLOCK').kind === 'ALLOWED'} />
      <PauseOrResume run={run} accessOf={accessOf} />
      <CommandButton
        label="Cancel"
        hint="End the run as cancelled. Steps that wait are stopped; running steps finish."
        access={accessOf('CANCEL')}
        isFinal
        subject={name}
        title={`Cancel ${name}`}
        effects={<EndEffects detail={detail} end="cancelled" />}
        confirm="cancel the run"
        done="cancelled"
        send={request => commandWorkflow(id, { name: 'cancel', running_steps: 'LET_RUNNING_STEPS_FINISH' }, request)}
        refreshKeys={REFRESH_KEYS}
      />
      <CommandButton
        label="Fail"
        hint="End the run as failed. Steps that wait are stopped; running steps finish."
        access={accessOf('FAIL')}
        isFinal
        subject={name}
        title={`Fail ${name}`}
        effects={<EndEffects detail={detail} end="failed" />}
        confirm="fail the run"
        done="failed"
        send={request => commandWorkflow(id, { name: 'fail', running_steps: 'LET_RUNNING_STEPS_FINISH' }, request)}
        refreshKeys={REFRESH_KEYS}
      />
    </>
  );
}
