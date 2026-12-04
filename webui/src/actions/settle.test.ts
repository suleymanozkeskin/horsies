import { describe, expect, it } from 'vitest';

import {
  entityOf,
  executingNodeCount,
  isTaskActionSettled,
  isWorkflowActionSettled,
} from '@/actions/settle';
import type { TaskDetail } from '@/types/tasks';
import type { WorkflowNode, WorkflowRunDetail, WorkflowRunState } from '@/types/workflows';

const leaf = (status: string, retryCount: number) => ({
  task_id: 't1',
  status,
  error_code: null,
  failed_reason: null,
  retry_count: retryCount,
  max_retries: 3,
  enqueued_at: null,
  started_at: null,
  completed_at: null,
  failed_at: null,
  queue_seconds: null,
  execution_seconds: null,
  worker_hostname: null,
  good_until: null,
  trace_id: null,
});

const taskDetail = (status: string, retryCount = 0): TaskDetail => ({
  task_row: leaf(status, retryCount),
  task_name: 'demo',
  queue: 'default',
  priority: 0,
  task_origin: 'PLAIN',
  error_category: null,
  attempts: [],
  workflow_id: null,
  workflow_node_index: null,
});

const node = (taskIndex: number, nodeStatus: string): WorkflowNode => ({
  node_index: taskIndex,
  node_id: null,
  task_name: 'demo',
  node_status: nodeStatus,
  is_sub_workflow: false,
  sub_workflow_id: null,
  allow_failed_dependencies: { kind: 'none' },
  started_at: null,
  completed_at: null,
  execution_seconds: null,
  child_total: null,
  child_failed: null,
  timing: { kind: 'unavailable', reason: 'RUN_BEFORE_CAPTURE' },
});

const runDetail = (
  status: WorkflowRunState,
  nodes: WorkflowNode[] = []
): WorkflowRunDetail => ({
  run: {
    workflow_id: 'w1',
    workflow_name: 'demo',
    definition_key: null,
    status,
    created_at: null,
    completed_at: null,
    wall_seconds: null,
  },
  nodes,
  edges: [],
  failed_count: 0,
  failed_indices: [],
  trace_id: null,
  timing: {
    kind: 'unavailable',
    as_of: '2026-11-22T12:00:00.000000Z',
    captured_since: '2026-11-22T12:00:00.000000Z',
    reason: 'RUN_BEFORE_CAPTURE',
  },
});

describe('task cancel settling', () => {
  it('settles as soon as the row reads CANCELLED', () => {
    expect(
      isTaskActionSettled('task-cancel', taskDetail('CANCELLED'))
    ).toBe(true);
  });

  it('does not settle while the row still reads RUNNING', () => {
    expect(
      isTaskActionSettled('task-cancel', taskDetail('RUNNING'))
    ).toBe(false);
  });
});

describe('workflow settling', () => {
  it('pause settles at PAUSED, regardless of still-executing nodes', () => {
    expect(
      isWorkflowActionSettled(
        'workflow-pause',
        runDetail('PAUSED', [node(0, 'RUNNING')])
      )
    ).toBe(true);
  });

  it('resume settles at ACTIVE', () => {
    expect(isWorkflowActionSettled('workflow-resume', runDetail('ACTIVE'))).toBe(
      true
    );
    expect(isWorkflowActionSettled('workflow-resume', runDetail('PAUSED'))).toBe(
      false
    );
  });

  it('cancel needs CANCELLED and no schedulable nodes left', () => {
    expect(
      isWorkflowActionSettled(
        'workflow-cancel',
        runDetail('CANCELLED', [node(0, 'SKIPPED'), node(1, 'COMPLETED')])
      )
    ).toBe(true);
  });

  it.each(['PENDING', 'READY', 'ENQUEUED'])(
    'cancel does not settle while a node is still %s',
    status => {
      expect(
        isWorkflowActionSettled(
          'workflow-cancel',
          runDetail('CANCELLED', [node(0, status)])
        )
      ).toBe(false);
    }
  );

  it('cancel settles with draining nodes — draining is normal, not a failure', () => {
    expect(
      isWorkflowActionSettled(
        'workflow-cancel',
        runDetail('CANCELLED', [node(0, 'RUNNING')])
      )
    ).toBe(true);
  });
});

describe('draining count', () => {
  it('counts only nodes that are still executing', () => {
    expect(
      executingNodeCount(
        runDetail('CANCELLED', [
          node(0, 'RUNNING'),
          node(1, 'RUNNING'),
          node(2, 'SKIPPED'),
        ])
      )
    ).toBe(2);
  });
});

describe('entity routing', () => {
  it('routes each action to the surface that owns it', () => {
    expect(entityOf('task-cancel')).toBe('task');
    expect(entityOf('workflow-pause')).toBe('workflow');
    expect(entityOf('workflow-resume')).toBe('workflow');
    expect(entityOf('workflow-cancel')).toBe('workflow');
  });
});
