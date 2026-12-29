import { render, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import {
  ATTEMPT_MARKS,
  attemptKey,
  attemptMarkName,
  attemptWords,
  SegmentBar,
  STEP_MARKS,
  type Segment,
} from '@/components/views/marks';
import { markStyle } from '@/components/views/shared';
import { StepMark } from '@/components/views/state-mark';
import { taskDetail } from '@/test/fixtures';
import { runningTask } from '@/test/server-views';
import { STEP_STATES } from '@/types/server-codes';

const shares = (...parts: number[]): Segment[] =>
  parts.map((share, place) => ({ label: `part ${place}`, share, color: 'var(--info)', hint: 'a part' }));

describe('the bar of shares', () => {
  it('gives each segment its share of the whole bar', () => {
    render(<SegmentBar segments={shares(0.25, 0.5, 0.125, 0.125)} label="Seats" />);
    // The items of the flex row are the children of the bar: a width on
    // anything below them does not size them.
    const items = [...screen.getByRole('img', { name: 'Seats' }).children] as HTMLElement[];
    expect(items.map(item => item.style.width)).toEqual(['25%', '50%', '12.5%', '12.5%']);
  });

  it('draws no segment for a share of zero', () => {
    render(<SegmentBar segments={shares(0.5, 0, 0, 0.5)} label="Seats" />);
    expect(screen.getByRole('img', { name: 'Seats' }).children).toHaveLength(2);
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
