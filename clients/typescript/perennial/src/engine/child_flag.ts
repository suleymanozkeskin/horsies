// The flag that a worker puts in front of the socket descriptor and pid of a child process.

export const CHILD_MODE_FLAG = "--perennial-child";

/** Index of the child flag in `argv`, or `undefined` when the process is not a child. Pure. */
export function childFlagIndex(argv: readonly string[]): number | undefined {
  const index = argv.indexOf(CHILD_MODE_FLAG);

  return index === -1 ? undefined : index;
}
