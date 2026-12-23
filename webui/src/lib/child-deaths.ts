// The squares that stand for the deaths of child processes.

/** The most squares of one row: they fit the narrowest column of the page. */
const SQUARES_MAXIMUM = 20;

/** How many deaths one square stands for, the same in each row, when the
 * largest row has `most` deaths. */
export const deathsPerSquare = (most: number): number => Math.max(1, Math.ceil(most / SQUARES_MAXIMUM));

/** The squares of `deaths`. A rest has a square too. */
export const squaresOf = (deaths: number, perSquare: number): number => Math.ceil(deaths / perSquare);

/** What a signal says about a death, for the signals that a child process gets
 * most. `null`: the number says it alone. */
export function signalWords(signal: number): string | null {
  switch (signal) {
    case 6:
      return 'aborted';
    case 9:
      return 'killed';
    case 11:
      return 'memory fault';
    case 15:
      return 'asked to end';
    default:
      return null;
  }
}
