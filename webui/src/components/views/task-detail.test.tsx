// The detail of a task run, drawn from the JSON examples that the core writes
// (`test/server-views.ts`).

import { cleanup, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { TaskDetailPanel } from '@/components/views/task-detail';
import { formatTime } from '@/lib/format-duration';
import { renderWithQueries, stubServer } from '@/test/render';
import { actingMeta, completedTask, failedTask } from '@/test/server-views';
import type { StartedBy, TaskDetail } from '@/types/api';

async function renderTask(detail: TaskDetail): Promise<HTMLElement> {
  const id = detail.run.task_run_id;
  stubServer({ '/meta': actingMeta, [`/tasks/${id}`]: detail });
  renderWithQueries(<TaskDetailPanel taskRunId={id} layout="page" onOpen={vi.fn()} />);
  return screen.findByLabelText('Task run detail');
}

afterEach(() => {
  vi.unstubAllGlobals();
});

describe('the detail of a task run', () => {
  it('says in words how the child process of the last attempt ended', async () => {
    const detail = await renderTask(failedTask);
    expect(detail.textContent).toContain('child processsignal 9');
  });

  // guarantee: E07p
  it('shows the values that the run published', async () => {
    const detail = await renderTask(completedTask);
    expect(detail.textContent).toContain('9007199254740993');
  });

  it('names the latest start of a run that has one, and no deadline', async () => {
    const start_by = '2026-12-23T05:26:40Z';
    const bounded = await renderTask({ ...completedTask, run: { ...completedTask.run, start_by } });
    expect(bounded.textContent).toContain(`start by${formatTime(start_by)}`);
    expect(bounded.textContent).not.toContain('deadline');
    cleanup();

    const free = await renderTask({ ...completedTask, run: { ...completedTask.run, start_by: null } });
    expect(free.textContent).not.toContain('start by');
  });

  it('names who sent the run, with a link to a run that did', async () => {
    const sentBy = (started_by: StartedBy): TaskDetail => ({ ...completedTask, run: { ...completedTask.run, started_by } });

    const step = await renderTask(sentBy({ kind: 'WORKFLOW_RUN', run_id: 'wr_parent12', step_seq: 3 }));
    expect(step.querySelector('a[href$="/runs/wr_parent12"]')).not.toBeNull();
    expect(step.textContent).toContain(', step 3');
    cleanup();

    const unknown = await renderTask(sentBy({ kind: 'NONE' }));
    expect(unknown.textContent).toContain('sent bynot recorded');
  });
});
