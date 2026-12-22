// The steps of a workflow run as rows. A graph shows every node with the
// nodes that it waits for. A durable function shows the steps that are open or
// failed and the ones that ran a child; the strip above shows the whole record.

import type { ReactNode } from 'react';

import { Button } from '@/components/ui/button';
import { Hint } from '@/components/ui/hint';
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '@/components/ui/table';
import { runOfStep, STEP_MARKS } from '@/components/views/marks';
import type { RunToOpen } from '@/components/views/run-trail';
import { markStyle, shortIdText } from '@/components/views/shared';
import { formatRelative, formatTime } from '@/lib/format-duration';
import { statusLabel } from '@/lib/status-utils';
import type { GraphNode, Step, StepState } from '@/types/api';

const isOpen = (state: StepState): boolean => {
  switch (state) {
    case 'PENDING':
    case 'READY':
    case 'STARTED':
      return true;
    case 'SUCCEEDED':
    case 'FAILED':
    case 'SKIPPED':
    case 'CANCELLED':
    case 'RELEASED':
      return false;
  }
};

/** The words for the time of a step that waits: when a sleep wakes, or when
 * a wait gives up. `null`: the step has no such time. */
export function dueText(step: Step): string | null {
  if (step.due_at === null) {
    return null;
  }
  const when = formatRelative(step.due_at);
  if (!isOpen(step.state)) {
    return step.kind === 'SLEEP' ? `wake time ${when}` : `deadline ${when}`;
  }
  return step.kind === 'SLEEP' ? `wakes ${when}` : `gives up ${when}`;
}

/** Layout tuning: how many of the nodes that a node waits for have their name
 * in the row. A higher number makes the rows of wide joins longer. */
const NAMED_DEPENDENCIES = 4;

/** The name of each node, by its step number. */
export const nodeNames = (graph: GraphNode[]): Map<number, string> =>
  new Map(graph.map(node => [node.step_seq, node.node_id]));

/** The nodes that `node` waits for: the first ones by name, then the count of
 * the others. */
export function waitsForText(node: GraphNode, names: Map<number, string>): string {
  const edges = node.depends_on;
  if (edges.length === 0) {
    return 'nothing';
  }
  const named = edges.slice(0, NAMED_DEPENDENCIES).map(edge => {
    const name = names.get(edge.from_step_seq) ?? `step ${edge.from_step_seq}`;
    return edge.allow_failure ? `${name} (or its failure)` : name;
  });
  const more = edges.length - named.length;
  return more === 0 ? named.join(', ') : `${named.join(', ')} and ${more} more`;
}

/** The state of a step, with the code of its error when it failed. */
function StateCell({ step }: { step: Step }): ReactNode {
  const mark = STEP_MARKS[step.state];
  return (
    <>
      <Hint text={mark.hint} className="inline-flex items-center gap-1.5">
        <span className="inline-block size-2.5 rounded-sm" style={markStyle(mark)} aria-hidden />
        {mark.label}
      </Hint>
      {step.error_code !== null && <span className="ml-2 font-mono text-xs">{step.error_code}</span>}
    </>
  );
}

function DueCell({ step }: { step: Step }): ReactNode {
  const text = dueText(step);
  if (text === null || step.due_at === null) {
    return null;
  }
  return <Hint text={formatTime(step.due_at)}>{text}</Hint>;
}

/** The run that the step works through: a child run or a task run. */
function RunCell({ step, onOpen }: { step: Step; onOpen: (run: RunToOpen) => void }): ReactNode {
  const run = runOfStep(step);
  if (run === null) {
    return null;
  }
  return (
    <Button variant="outline" size="sm" className="h-6 px-2 text-xs" onClick={() => onOpen(run)}>
      Open {run.kind === 'WORKFLOW_RUN' ? 'child run' : 'task run'} {shortIdText(run.runId)}
    </Button>
  );
}

function DurableRows({ steps, onOpen }: { steps: Step[]; onOpen: (run: RunToOpen) => void }): ReactNode {
  return (
    <>
      {steps.map(step => (
        <TableRow key={step.step_seq}>
          <TableCell className="font-mono">{step.step_seq}</TableCell>
          <TableCell>{statusLabel(step.kind)}</TableCell>
          <TableCell>
            <StateCell step={step} />
          </TableCell>
          <TableCell>
            <DueCell step={step} />
          </TableCell>
          <TableCell>
            <RunCell step={step} onOpen={onOpen} />
          </TableCell>
        </TableRow>
      ))}
    </>
  );
}

function GraphRows({
  graph,
  steps,
  onOpen,
}: {
  graph: GraphNode[];
  steps: Step[];
  onOpen: (run: RunToOpen) => void;
}): ReactNode {
  const stepOf = new Map(steps.map(step => [step.step_seq, step]));
  const names = nodeNames(graph);
  return (
    <>
      {graph.map(node => {
        const step = stepOf.get(node.step_seq);
        return (
          <TableRow key={node.step_seq}>
            <TableCell className="font-mono">{node.node_id}</TableCell>
            <TableCell>{statusLabel(node.kind)}</TableCell>
            <TableCell>{step !== undefined && <StateCell step={step} />}</TableCell>
            <TableCell>{waitsForText(node, names)}</TableCell>
            <TableCell>{step !== undefined && <DueCell step={step} />}</TableCell>
            <TableCell>{step !== undefined && <RunCell step={step} onOpen={onOpen} />}</TableCell>
          </TableRow>
        );
      })}
    </>
  );
}

const DURABLE_COLUMNS = ['step', 'kind', 'state', 'time', 'run'];
const GRAPH_COLUMNS = ['node', 'kind', 'state', 'waits for', 'time', 'run'];

export function StepTable({
  steps,
  graph,
  onOpen,
}: {
  steps: Step[];
  graph: GraphNode[] | null;
  onOpen: (run: RunToOpen) => void;
}): ReactNode {
  const listed = steps.filter(
    step => isOpen(step.state) || step.state === 'FAILED' || step.child_workflow_run_id !== null
  );
  if (graph === null && listed.length === 0) {
    return null;
  }
  return (
    <div className="max-h-96 overflow-auto [&_td]:px-3 [&_td]:py-1.5 [&_th]:h-8 [&_th]:px-3">
      <Table aria-label={graph === null ? 'Open and failed steps, child runs' : 'Nodes'}>
        <TableHeader>
          <TableRow>
            {(graph === null ? DURABLE_COLUMNS : GRAPH_COLUMNS).map(column => (
              <TableHead key={column}>{column}</TableHead>
            ))}
          </TableRow>
        </TableHeader>
        <TableBody>
          {graph === null ? (
            <DurableRows steps={listed} onOpen={onOpen} />
          ) : (
            <GraphRows graph={graph} steps={steps} onOpen={onOpen} />
          )}
        </TableBody>
      </Table>
    </div>
  );
}
