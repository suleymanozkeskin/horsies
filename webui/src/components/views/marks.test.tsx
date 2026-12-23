import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import {
  ATTEMPT_MARKS,
  attemptKey,
  attemptMarkName,
  attemptWords,
  childCounts,
  OCCUPANCY_KEY,
  Occupancy,
  occupancyModel,
  SEAT_KEY,
  seatSegments,
  SegmentBar,
  STEP_MARKS,
} from '@/components/views/marks';
import { markStyle } from '@/components/views/shared';
import { StepMark } from '@/components/views/state-mark';
import { taskDetail, workers } from '@/test/fixtures';
import { runningTask, workerFacts } from '@/test/server-views';
import { STEP_STATES } from '@/types/server-codes';

describe('the bar of shares', () => {
  it('gives each segment its share of the whole bar', () => {
    render(<SegmentBar segments={seatSegments({ isolated: 2, shared_async: 4, shared_thread: 1, down: 1 })} label="Seats" />);
    // The items of the flex row are the children of the bar: a width on
    // anything below them does not size them.
    const items = [...screen.getByRole('img', { name: 'Seats' }).children] as HTMLElement[];
    expect(items.map(item => item.style.width)).toEqual(['25%', '50%', '12.5%', '12.5%']);
  });

  it('draws no segment for a share of zero', () => {
    render(<SegmentBar segments={seatSegments({ isolated: 1, shared_async: 0, shared_thread: 0, down: 1 })} label="Seats" />);
    expect(screen.getByRole('img', { name: 'Seats' }).children).toHaveLength(2);
  });
});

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
    expect(childCounts(snapshot?.children ?? [])).toEqual({ SERVING: 1, CLOSING: 0, DRAINING: 1, KILLED: 0 });
    const served = workerFacts.workers.flatMap(worker => worker.snapshot?.children ?? []);
    expect(childCounts(served)).toEqual({ SERVING: 1, CLOSING: 1, DRAINING: 1, KILLED: 1 });
  });
});

describe('the steps of a run', () => {
  it('gives each state a mark that looks like no other mark', () => {
    const looks = STEP_STATES.map(state => JSON.stringify(markStyle(STEP_MARKS[state])));
    expect(new Set(looks).size).toBe(STEP_STATES.length);
  });

  it('gives each state a sign of its own, so that no state is a colour alone', () => {
    render(STEP_STATES.map(state => <StepMark key={state} state={state} />));
    const signs = STEP_STATES.map(state => screen.getByRole('img', { name: STEP_MARKS[state].label }));
    expect(new Set(signs.map(sign => sign.innerHTML)).size).toBe(STEP_STATES.length);
  });
});

describe('the attempts of a task run', () => {
  it('says what each attempt did, with its worker and its error', () => {
    const [first, second] = taskDetail.attempts;
    expect(attemptWords(first!)).toBe('attempt 1: replaced by a retry on worker 7, error TIMEOUT');
    expect(attemptWords(second!)).toBe('attempt 2: completed on worker 7');
  });

  it('says that a drain released an attempt, and which worker goes on with it', () => {
    expect(runningTask.attempts.map(attemptWords)).toEqual([
      'attempt 1: replaced by a retry on worker 7, error TASK_TIMEOUT',
      'attempt 2: released at the drain of worker 7',
      'attempt 2: begun on worker 8',
    ]);
  });

  it('has a mark of its own for each way that an attempt stands', () => {
    expect(runningTask.attempts.map(attemptMarkName)).toEqual(['retried', 'released', 'live']);
    const looks = Object.values(ATTEMPT_MARKS).map(item => JSON.stringify(markStyle(item)));
    expect(new Set(looks).size).toBe(looks.length);
  });

  it('has a key entry for each mark that the attempts have, and for no other', () => {
    expect(attemptKey(taskDetail.attempts).map(item => item.label)).toEqual(['retried', 'completed']);
    expect(attemptKey(runningTask.attempts).map(item => item.label)).toEqual([
      'live',
      'released at a drain',
      'retried',
    ]);
  });
});
