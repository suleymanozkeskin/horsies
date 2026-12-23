import { describe, expect, it } from 'vitest';

import { settingTime, startedWith, startLine } from '@/lib/started-with';
import { workerConfiguration } from '@/test/server-views';
import type { WorkerConfiguration } from '@/types/api';

const CONFIGURATION: WorkerConfiguration = workerConfiguration;
const PROFILE = CONFIGURATION.profile!;

const valuesOf = (configuration: WorkerConfiguration, title: string, served: string[] | null = ['default']) =>
  startedWith(configuration, served)
    .find(group => group.title === title)
    ?.settings.map(({ label, value }) => `${label}: ${value}`);

describe('the time of a setting', () => {
  it('is exact, with no unit that is zero', () => {
    expect([0, 250, 2_000, 60_000, 185_000, 300_500, 86_400_000].map(settingTime)).toEqual(['0s', '250ms', '2s', '1m', '3m 5s', '5m 500ms', '24h']);
  });
});

describe('what a worker started with', () => {
  it('has the seats of each mode that the profile starts', () => {
    expect(valuesOf(CONFIGURATION, 'seats')).toEqual(['isolated: 2', 'async: 40 (2 × 20)', 'claims past the seats: 0']);
  });

  it('has the queues that the worker serves, the first one claimed first', () => {
    expect(valuesOf(CONFIGURATION, 'queues, by priority', ['default', 'reports'])).toEqual(['reports: 10', 'default: 50']);
    expect(valuesOf(CONFIGURATION, 'queues, by priority', ['default'])).toEqual(['default: 50']);
    expect(valuesOf(CONFIGURATION, 'queues, by priority', null)).toBeUndefined();
  });

  it('says that a rule has no limit', () => {
    expect(valuesOf(CONFIGURATION, 'a child is replaced')).toEqual([
      'isolated, after: 100 tasks',
      'isolated, above: no limit',
      'async, after: no limit',
      'async, above: 512 MiB',
    ]);
  });

  it('has the connections of the worker and of each child', () => {
    expect(valuesOf(CONFIGURATION, 'connections, at most')).toEqual(['worker process: 10', 'each isolated child: 2', 'each async child: 20']);
  });

  it('has no turns for an app with no workflow', () => {
    expect(valuesOf(CONFIGURATION, 'turns')).toHaveLength(4);
    expect(valuesOf({ ...CONFIGURATION, profile: { ...PROFILE, turns: null } }, 'turns')).toBeUndefined();
  });

  it('has only its queues and two times for a worker with no profile', () => {
    const groups = startedWith({ ...CONFIGURATION, profile: null }, ['default']);
    expect(groups.map(({ title, settings }) => [title, settings.length])).toEqual([
      ['queues, by priority', 1],
      ['life', 2],
    ]);
  });
});

describe('the line of a card', () => {
  it('has the main settings, and a limit of the children only when all have the same', () => {
    expect(startLine(CONFIGURATION)).toBe('beat 30s · 5m at a stop · 0 claims past the seats · turns 2s linger, 1m at most');
    const same = { ...PROFILE, shared_async: { ...PROFILE.shared_async!, replaced_after_tasks: 100 }, turns: null };
    expect(startLine({ ...CONFIGURATION, profile: same })).toBe('beat 30s · 5m at a stop · 0 claims past the seats · 100 tasks a child');
    expect(startLine({ ...CONFIGURATION, profile: null })).toBe('no profile · claim lease 1m');
  });
});
