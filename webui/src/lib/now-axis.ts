// The axis of the distance from now: now in the middle, the past at the left
// and the future at the right, both on one log scale. Pure.

const SECOND = 1_000;
const MINUTE = 60 * SECOND;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;

/** A distance below this is drawn at now: a log scale has no zero. */
const LEAST_MS = 300;

/** The labeled distances. */
const MARKS: { ms: number; text: string }[] = [
  { ms: SECOND, text: '1s' },
  { ms: 10 * SECOND, text: '10s' },
  { ms: MINUTE, text: '1m' },
  { ms: 10 * MINUTE, text: '10m' },
  { ms: HOUR, text: '1h' },
  { ms: DAY, text: '1d' },
  { ms: 10 * DAY, text: '10d' },
  { ms: 100 * DAY, text: '100d' },
  { ms: 1_000 * DAY, text: '1000d' },
];

/** The part of the width that each side uses, so that a mark at its end does
 * not touch the edge. */
const SIDE_PCT = 48.5;

export interface NowAxis {
  /** The distance at both ends: a day, or the labeled distance that holds the
   * farthest one. */
  endMs: number;
}

export const nowAxis = (farthestMs: number): NowAxis => ({
  endMs: MARKS.find(({ ms }) => ms >= Math.max(farthestMs, DAY))?.ms ?? farthestMs,
});

/** The place of a distance from now, in percent of the axis. */
export function nowPct({ endMs }: NowAxis, distanceMs: number): number {
  const size = Math.min(Math.max(Math.abs(distanceMs), LEAST_MS), endMs);
  const share = Math.log10(size / LEAST_MS) / Math.log10(endMs / LEAST_MS);
  return 50 + Math.sign(distanceMs) * share * SIDE_PCT;
}

export interface NowTick {
  pct: number;
  text: string;
}

/** The labeled lines of both sides, without now. */
export const nowTicks = (axis: NowAxis): NowTick[] =>
  MARKS.filter(({ ms }) => ms <= axis.endMs).flatMap(({ ms, text }) => [
    { pct: nowPct(axis, -ms), text: `−${text}` },
    { pct: nowPct(axis, ms), text: `+${text}` },
  ]);
