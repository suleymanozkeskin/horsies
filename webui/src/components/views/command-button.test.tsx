import { fireEvent, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { CommandButton } from '@/components/views/command-button';
import { renderWithQueries } from '@/test/render';

afterEach(() => {
  vi.unstubAllGlobals();
});

const refused = async () =>
  new Response(JSON.stringify({ code: 'RUN_ALREADY_ENDED', detail: 'ended as COMPLETED' }), { status: 409 });

describe('the command button', () => {
  it('draws nothing while actions are off', () => {
    renderWithQueries(
      <CommandButton label="Pause" hint="h" enabled={false} send={vi.fn()} refreshKeys={[]} />
    );
    expect(screen.queryByText('Pause')).toBeNull();
  });

  it('asks for a reason before it sends, and shows the closed code of a 409', async () => {
    const { apiPost } = await import('@/lib/http');
    vi.stubGlobal('fetch', vi.fn(refused));
    renderWithQueries(
      <CommandButton
        label="Cancel run"
        hint="h"
        enabled
        send={reason => apiPost('/tasks/x/cancel', { reason })}
        refreshKeys={[]}
      />
    );

    fireEvent.click(screen.getByText('Cancel run'));
    expect((screen.getByText('Confirm Cancel run') as HTMLButtonElement).disabled).toBe(true);
    fireEvent.change(screen.getByLabelText('Reason for Cancel run'), { target: { value: 'stop' } });
    fireEvent.click(screen.getByText('Confirm Cancel run'));

    await waitFor(() => expect(screen.getByRole('status').textContent).toBe('RUN_ALREADY_ENDED: ended as COMPLETED'));
  });
});
