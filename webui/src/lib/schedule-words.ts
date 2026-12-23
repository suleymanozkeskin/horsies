// The pattern of a schedule in words. The server sends the pattern as its JSON
// text, with the member `kind`.

type Weekday = 'monday' | 'tuesday' | 'wednesday' | 'thursday' | 'friday' | 'saturday' | 'sunday';

type NumberTerm =
  | { kind: 'every' }
  | { kind: 'step'; step: number }
  | { kind: 'values'; values: number[] }
  | { kind: 'range'; start: number; end: number; step?: number };

type NameTerm =
  | { kind: 'every' }
  | { kind: 'enum_values'; values: string[] }
  | { kind: 'enum_range'; start: string; end: string; step?: number }
  | { kind: 'enum_step'; step: number };

type DaySelector =
  | { kind: 'every_day' }
  | { kind: 'by_month_day'; day_of_month: NumberTerm[] }
  | { kind: 'by_weekday'; day_of_week: NameTerm[] }
  | { kind: 'either_day' | 'both_days'; day_of_month: NumberTerm[]; day_of_week: NameTerm[] };

export type SchedulePattern =
  | { kind: 'interval'; every: string }
  | { kind: 'hourly'; minute: number; second?: number }
  | { kind: 'daily'; time: string }
  | { kind: 'weekly'; weekdays: Weekday[]; time: string }
  | { kind: 'monthly'; day_of_month: number; time: string }
  | { kind: 'cron'; minute: NumberTerm[]; hour: NumberTerm[]; month: NameTerm[]; day: DaySelector };

/** `monday` as `Mon`. */
const shortName = (name: string): string => `${name.charAt(0).toUpperCase()}${name.slice(1, 3)}`;

/** `03:30:00` as `03:30`; seconds stay when they are not zero. */
const timeOfDay = (time: string): string => time.replace(/^(\d\d:\d\d):00$/, '$1');

const twoDigits = (value: number): string => String(value).padStart(2, '0');

/** `P1DT1M30S` as `1d 1m 30s`: the server writes days, hours, minutes and
 * seconds only. */
const lengthText = (iso: string): string => (iso.match(/\d+[DHMS]/g) ?? [iso]).map(part => part.toLowerCase()).join(' ');

const withStep = (range: string, step: number | undefined): string => (step === undefined || step === 1 ? range : `${range}/${step}`);

function numberTerm(term: NumberTerm): string {
  switch (term.kind) {
    case 'every':
      return '*';
    case 'step':
      return `*/${term.step}`;
    case 'values':
      return term.values.join(',');
    case 'range':
      return withStep(`${term.start}-${term.end}`, term.step);
  }
}

function nameTerm(term: NameTerm): string {
  switch (term.kind) {
    case 'every':
      return '*';
    case 'enum_values':
      return term.values.map(shortName).join(',');
    case 'enum_range':
      return withStep(`${shortName(term.start)}-${shortName(term.end)}`, term.step);
    case 'enum_step':
      return `*/${term.step}`;
  }
}

const numbers = (terms: NumberTerm[]): string => terms.map(numberTerm).join(',');
const names = (terms: NameTerm[]): string => terms.map(nameTerm).join(',');

/** The day of the month and the weekday of a cron pattern, and what the five
 * fields do not say: whether one of the two is enough. */
function dayFields(day: DaySelector): { monthDay: string; weekday: string; note: string } {
  switch (day.kind) {
    case 'every_day':
      return { monthDay: '*', weekday: '*', note: '' };
    case 'by_month_day':
      return { monthDay: numbers(day.day_of_month), weekday: '*', note: '' };
    case 'by_weekday':
      return { monthDay: '*', weekday: names(day.day_of_week), note: '' };
    case 'either_day':
      return { monthDay: numbers(day.day_of_month), weekday: names(day.day_of_week), note: ' (either day)' };
    case 'both_days':
      return { monthDay: numbers(day.day_of_month), weekday: names(day.day_of_week), note: ' (both days)' };
  }
}

export function patternWords(pattern: SchedulePattern): string {
  switch (pattern.kind) {
    case 'interval':
      return `every ${lengthText(pattern.every)}`;
    case 'hourly':
      return `hourly at :${twoDigits(pattern.minute)}${pattern.second ? `:${twoDigits(pattern.second)}` : ''}`;
    case 'daily':
      return `daily at ${timeOfDay(pattern.time)}`;
    case 'weekly':
      return `${pattern.weekdays.map(shortName).join(', ')} at ${timeOfDay(pattern.time)}`;
    case 'monthly':
      return `day ${pattern.day_of_month} of the month at ${timeOfDay(pattern.time)}`;
    case 'cron': {
      const { monthDay, weekday, note } = dayFields(pattern.day);
      return `cron ${numbers(pattern.minute)} ${numbers(pattern.hour)} ${monthDay} ${names(pattern.month)} ${weekday}${note}`;
    }
  }
}

/** The words of the pattern text of the server. A text that is no JSON is
 * shown as it is. */
export function patternTextWords(text: string): string {
  let pattern: SchedulePattern;
  try {
    pattern = JSON.parse(text) as SchedulePattern;
  } catch {
    return text;
  }
  return patternWords(pattern);
}
