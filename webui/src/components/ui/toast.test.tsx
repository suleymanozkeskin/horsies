// The auto-dismiss timers of the toasts: none outlives its toast or the provider.

import { act, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { ToastProvider, useToast } from '@/components/ui/toast';

type Controls = ReturnType<typeof useToast>;

const DURATION_MS = 1_000;

/** Draws a provider and gives its controls. */
function shownProvider(): { controls: Controls; unmount: () => void } {
  const seen: Controls[] = [];
  const Probe = (): null => {
    seen.push(useToast());
    return null;
  };
  const { unmount } = render(
    <ToastProvider>
      <Probe />
    </ToastProvider>
  );
  return { controls: seen[0]!, unmount };
}

const saved = (controls: Controls): number =>
  controls.notify({ tone: 'success', title: 'Saved', durationMs: DURATION_MS });

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
});
afterEach(() => {
  vi.useRealTimers();
});

describe('the auto-dismiss timer of a toast', () => {
  it('takes the toast away after its duration', () => {
    const { controls } = shownProvider();
    act(() => void saved(controls));
    expect(screen.getByRole('status').textContent).toContain('Saved');

    act(() => void vi.advanceTimersByTime(DURATION_MS));

    expect(screen.queryByRole('status')).toBeNull();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('is cleared when the toast is dismissed before', () => {
    const { controls } = shownProvider();
    let id = 0;
    act(() => {
      id = saved(controls);
    });
    expect(vi.getTimerCount()).toBe(1);

    act(() => controls.dismiss(id));

    expect(screen.queryByRole('status')).toBeNull();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('is cleared for each pending toast when the provider unmounts', () => {
    const { controls, unmount } = shownProvider();
    act(() => {
      saved(controls);
      saved(controls);
    });
    expect(vi.getTimerCount()).toBe(2);

    unmount();

    expect(vi.getTimerCount()).toBe(0);
  });

  it('does not start for a notification after the unmount', () => {
    const { controls, unmount } = shownProvider();
    unmount();

    saved(controls);

    expect(vi.getTimerCount()).toBe(0);
  });
});
