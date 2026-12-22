// The detail of a task run, drawn from the JSON examples that the core writes
// (`test/server-views.ts`).

import { screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { TaskDetailPanel } from '@/components/views/task-detail';
import { renderWithQueries, stubServer } from '@/test/render';
import { actingMeta, completedTask, failedTask } from '@/test/server-views';
import type { TaskDetail } from '@/types/api';

async function renderTask(detail: TaskDetail): Promise<HTMLElement> {
  const id = detail.run.task_run_id;
  stubServer({ '/meta': actingMeta, [`/tasks/${id}`]: detail });
  renderWithQueries(<TaskDetailPanel taskRunId={id} />);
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
});
