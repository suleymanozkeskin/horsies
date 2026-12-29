// The id of an operator command: a UUIDv7 (RFC 9562, section 5.7). The page
// makes it, so that a repeat after a lost answer is the same command and the
// server does it at most once.

/** The bits of a UUIDv7 that `random` gives: 10 bytes. */
const RANDOM_BYTES = 10;
const TIME_BYTES = 6;

/** The UUIDv7 of the time `epochMs` with the 10 bytes `random`. */
export function uuid7(epochMs: number, random: Uint8Array): string {
  if (random.length !== RANDOM_BYTES) {
    throw new Error(`a UUIDv7 needs ${RANDOM_BYTES} random bytes, not ${random.length}`);
  }
  const time = epochMs.toString(16).padStart(TIME_BYTES * 2, '0');
  const tail = [...random].map(byte => byte.toString(16).padStart(2, '0')).join('');
  // The version is 7; the variant takes the first two bits of its group.
  const variant = ((random[2] ?? 0) & 0x3f) | 0x80;
  return [
    time.slice(0, 8),
    time.slice(8),
    `7${tail.slice(1, 4)}`,
    `${variant.toString(16)}${tail.slice(6, 8)}`,
    tail.slice(8),
  ].join('-');
}

/** A new command id of the clock of the browser. */
export const newCommandId = (): string => uuid7(Date.now(), crypto.getRandomValues(new Uint8Array(RANDOM_BYTES)));

/** The id of the second command of a pair, from the id of the first: a repeat
 * of the pair sends the same two ids. Only the last random bit differs. */
export const pairedCommandId = (id: string): string => `${id.slice(0, -1)}${(parseInt(id.slice(-1), 16) ^ 1).toString(16)}`;
