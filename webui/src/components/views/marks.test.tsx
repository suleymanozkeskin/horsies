import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import {
  ATTEMPT_KEY,
  attemptColor,
  attemptWords,
  childCounts,
  OCCUPANCY_KEY,
  Occupancy,
  occupancyModel,
  SEAT_KEY,
  seatSegments,
  STEP_KEY,
  stepColor,
  StepStrip,
} from '@/components/views/marks';
import { taskDetail, workers, workflowDetail } from '@/test/fixtures';

describe('the occupancy of a run limit', () => {
  it('splits the places into held and free', () => {
    const model = occupancyModel(10, 4, 0);
    expect(model.segments.map(s => [s.label, s.share])).toEqual([
      ['held', 0.4],
      ['free', 0.6],
    ]);
    expect(model.full).toBe(false);
  });

  it('is full when every place is held, and never draws more than its places', () => {
    const model = occupancyModel(4, 9, 3);
    expect(model.full).toBe(true);
    expect(model.segments[0]?.share).toBe(1);
    expect(model.segments[1]?.share).toBe(0);
    expect(model.waiters).toBe(3);
  });

  it('draws the waiters as a count with its own hint', () => {
    render(<Occupancy maxOpen={4} holders={4} waiters={6} />);
    expect(screen.getByText('4/4')).toBeTruthy();
    expect(screen.getByText('6 waiting')).toBeTruthy();
    expect(screen.getByRole('img', { name: '4 of 4 places held, 6 waiting' })).toBeTruthy();
  });

  it('has a key entry for each mark that it draws', () => {
    const labels = OCCUPANCY_KEY.map(item => item.label);
    expect(labels).toEqual(['held place', 'free place', 'waiting']);
  });
});

describe('the seats of a worker', () => {
  it('takes each share from the total of the seats', () => {
    const segments = seatSegments({ isolated: 2, shared_async: 4, shared_thread: 0, down: 2 });
    expect(segments.map(s => [s.label, s.share])).toEqual([
      ['isolated', 0.25],
      ['shared async', 0.5],
      ['shared thread', 0],
      ['down', 0.25],
    ]);
  });

  it('has no share when the worker has no seat', () => {
    const segments = seatSegments({ isolated: 0, shared_async: 0, shared_thread: 0, down: 0 });
    expect(segments.every(s => s.share === 0)).toBe(true);
  });

  it('has a key entry of the same color for each segment', () => {
    const colors = seatSegments({ isolated: 1, shared_async: 1, shared_thread: 1, down: 1 }).map(s => s.color);
    expect(SEAT_KEY.map(item => item.color)).toEqual(colors);
  });

  it('counts the child processes by state', () => {
    const snapshot = workers[0]?.snapshot;
    expect(snapshot).not.toBeNull();
    expect(childCounts(snapshot?.children ?? [])).toEqual({ SERVING: 1, DRAINING: 1, KILLED: 0 });
  });
});

describe('the steps of a run', () => {
  it('colors each state, and each key entry names a color that a step can have', () => {
    const colors = workflowDetail.steps.map(stepColor);
    expect(colors).toEqual(['var(--success)', 'var(--info)']);
    const keyColors = STEP_KEY.map(item => item.color);
    for (const color of colors) {
      expect(keyColors).toContain(color);
    }
  });

  it('draws one cell per step, with its state', () => {
    render(<StepStrip steps={workflowDetail.steps} />);
    expect(screen.getByRole('img', { name: '2 steps' })).toBeTruthy();
  });
});

describe('the attempts of a task run', () => {
  it('says what each attempt did, with its worker and its error', () => {
    const [first, second] = taskDetail.attempts;
    expect(attemptWords(first!)).toBe('attempt 1: replaced by a retry on worker 7, error TIMEOUT');
    expect(attemptWords(second!)).toBe('attempt 2: completed on worker 7');
  });

  it('colors a retried attempt apart from a completed one, both in the key', () => {
    const [first, second] = taskDetail.attempts;
    const keyColors = ATTEMPT_KEY.map(item => item.color);
    expect(keyColors).toContain(attemptColor(first!));
    expect(keyColors).toContain(attemptColor(second!));
    expect(attemptColor(first!)).not.toBe(attemptColor(second!));
  });
});
