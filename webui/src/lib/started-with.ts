// What a worker started with, in groups of settings with their words. Pure.

import type { ChildrenConfiguration, ProfileSettings, WorkerConfiguration, WorkerStart } from '@/types/api';

export interface Setting {
  label: string;
  value: string;
  hint: string;
}

export interface SettingGroup {
  title: string;
  settings: Setting[];
}

const BYTES_IN_A_MIB = 1_048_576;
const NO_LIMIT = 'no limit';

const count = (value: number): string => value.toLocaleString('en-US');

const TIME_UNITS = [
  { unit: 'h', ms: 3_600_000 },
  { unit: 'm', ms: 60_000 },
  { unit: 's', ms: 1_000 },
  { unit: 'ms', ms: 1 },
] as const;

/** The exact time of a setting: `3m 5s`. A measured time is rounded, a setting is not. */
export function settingTime(ms: number): string {
  const parts: string[] = [];
  let left = ms;
  for (const { unit, ms: size } of TIME_UNITS) {
    const whole = Math.floor(left / size);
    left -= whole * size;
    if (whole > 0) {
      parts.push(`${whole}${unit}`);
    }
  }
  return parts.length === 0 ? '0s' : parts.join(' ');
}

const childrenOf = ({ isolated, shared_async, shared_thread }: ProfileSettings): { mode: string; children: ChildrenConfiguration }[] =>
  [
    { mode: 'isolated', children: isolated },
    { mode: 'async', children: shared_async },
    { mode: 'thread', children: shared_thread },
  ].flatMap(({ mode, children }) => (children === null ? [] : [{ mode, children }]));

function seatsGroup(profile: ProfileSettings): SettingGroup {
  return {
    title: 'seats',
    settings: [
      ...childrenOf(profile).map(({ mode, children: { children, seats_per_child: seats } }) => ({
        label: mode,
        value: seats === 1 ? count(children) : `${count(children * seats)} (${children} × ${seats})`,
        hint: `${count(children)} child processes with ${seats === 1 ? 'one seat' : `${count(seats)} seats`} each.`,
      })),
      {
        label: 'claims past the seats',
        value: count(profile.claims_past_seats),
        hint: 'Tasks that the worker claims before a seat is free, so that a free seat starts at once.',
      },
    ],
  };
}

function connectionsGroup(profile: ProfileSettings): SettingGroup {
  return {
    title: 'connections, at most',
    settings: [
      { label: 'worker process', value: count(profile.connections), hint: 'Database connections of the worker process.' },
      ...childrenOf(profile).map(({ mode, children }) => ({
        label: `each ${mode} child`,
        value: count(children.connections_per_child),
        hint: 'Database connections that one child process opens for the code of the tasks.',
      })),
    ],
  };
}

function replacedGroup(profile: ProfileSettings): SettingGroup {
  return {
    title: 'a child is replaced',
    settings: childrenOf(profile).flatMap(({ mode, children: { replaced_after_tasks: tasks, replaced_above_bytes: bytes } }) => [
      {
        label: `${mode}, after`,
        value: tasks === null ? NO_LIMIT : `${count(tasks)} tasks`,
        hint: 'The worker starts a new process after this many tasks of the old one.',
      },
      {
        label: `${mode}, above`,
        value: bytes === null ? NO_LIMIT : `${count(Math.round(bytes / BYTES_IN_A_MIB))} MiB`,
        hint: 'The worker starts a new process when the memory of the old one reaches this size.',
      },
    ]),
  };
}

function lifeGroup({ death_span_ms, claim_lease_ms, profile }: WorkerConfiguration): SettingGroup {
  const dead = { label: 'declared dead after', value: settingTime(death_span_ms), hint: 'Another worker declares it dead when its beats stand still for this time.' };
  const lease = { label: 'claim lease', value: settingTime(claim_lease_ms), hint: 'Work that it claimed and did not begin goes back to its queue after this time.' };
  if (profile === null) {
    return { title: 'life', settings: [dead, lease] };
  }
  return {
    title: 'life',
    settings: [
      { label: 'beat', value: settingTime(profile.beat_interval_ms), hint: 'The time between two beats of the worker.' },
      { label: 'stops itself after', value: settingTime(profile.self_stop_after_ms), hint: 'The worker ends when no beat of it arrived for this time.' },
      dead,
      lease,
      { label: 'waits at a stop', value: settingTime(profile.drain_timeout_ms), hint: 'How long a stopping worker waits for its running work.' },
    ],
  };
}

function turnsGroup(turns: NonNullable<ProfileSettings['turns']>): SettingGroup {
  return {
    title: 'turns',
    settings: [
      { label: 'linger', value: settingTime(turns.linger_ms), hint: 'How long a turn keeps its seat to wait for the next result.' },
      { label: 'time slice', value: settingTime(turns.time_slice_ms), hint: 'After this time a turn takes no new work and gives its seat back.' },
      { label: 'time limit', value: settingTime(turns.time_limit_ms), hint: 'The worker ends a turn that runs longer.' },
      { label: 'crash limit', value: count(turns.crash_limit), hint: 'After this many crashes, refused statements and unreadable records with no good turn between them, the run goes to quarantine.' },
    ],
  };
}

/** What a worker started with, in one line for its card. */
export function startLine({ claim_lease_ms, profile }: WorkerStart): string {
  if (profile === null) {
    return `no profile · claim lease ${settingTime(claim_lease_ms)}`;
  }
  const limits = [...new Set(childrenOf(profile).map(({ children }) => children.replaced_after_tasks))];
  const replaced = limits.length === 1 && limits[0] != null ? [`${count(limits[0])} tasks a child`] : [];
  const { turns } = profile;
  return [
    `beat ${settingTime(profile.beat_interval_ms)}`,
    `${settingTime(profile.drain_timeout_ms)} at a stop`,
    `${count(profile.claims_past_seats)} claims past the seats`,
    ...replaced,
    ...(turns === null ? [] : [`turns ${settingTime(turns.linger_ms)} linger, ${settingTime(turns.time_limit_ms)} at most`]),
  ].join(' · ');
}

/** The settings of `configuration` in groups. `served`: the queues that the
 * worker serves, or `null` before its first snapshot, when no queue is shown. */
export function startedWith(configuration: WorkerConfiguration, served: readonly string[] | null): SettingGroup[] {
  const { profile, queues } = configuration;
  const own = queues.filter(({ queue }) => served?.includes(queue));
  const queuesGroup: SettingGroup = {
    title: 'queues, by priority',
    settings: own.map(({ queue, priority }) => ({ label: queue, value: count(priority), hint: 'A queue with a lower number is claimed first.' })),
  };
  const groups =
    profile === null
      ? [queuesGroup, lifeGroup(configuration)]
      : [
          seatsGroup(profile),
          queuesGroup,
          lifeGroup(configuration),
          ...(profile.turns === null ? [] : [turnsGroup(profile.turns)]),
          connectionsGroup(profile),
          replacedGroup(profile),
        ];
  return groups.filter(group => group.settings.length > 0);
}
