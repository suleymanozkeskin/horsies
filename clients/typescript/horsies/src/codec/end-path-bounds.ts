// The bounds of one slice of the end path of a returned result: the work that the loop of a child does between two
// turns. A slice ends when it spent `END_SLICE_VALUES` credits or wrote `END_SLICE_BYTES` characters, whichever comes
// first; the loop turns before the next slice starts.

/** The credits of one slice. A plain value costs one credit; a unit costs `END_SLICE_UNIT_WEIGHT`. */
export const END_SLICE_VALUES = 10_000;

/**
 * The credits of one unit: a value that the walker gives whole to the library codec (a conversion, a check, a
 * union, a time, a number that keeps its read-back, ...). A unit costs more than a plain value (it is written, parsed,
 * decoded twice, written again and compared), so a slice of units stays near the time of a slice of plain values.
 */
export const END_SLICE_UNIT_WEIGHT = 50;

/** The characters of text that one slice writes, and the most bytes of one piece that goes to the core. */
export const END_SLICE_BYTES = 1_048_576;
