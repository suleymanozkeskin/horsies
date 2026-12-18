// The flag that a worker puts in front of the socket descriptor and pid of a child process.

export const CHILD_MODE_FLAG = "--horsies-child";

/**
 * The arguments that the worker adds in front of the child flag: the program
 * arguments of the process, so a child starts the same entry point and module
 * as its worker. Pure.
 */
export function childLaunchArguments(argv: readonly string[]): string[] {
  return [...argv.slice(1), CHILD_MODE_FLAG];
}

/** Index of the child flag in `argv`, or `undefined` when the process is not a child. Pure. */
export function childFlagIndex(argv: readonly string[]): number | undefined {
  const index = argv.indexOf(CHILD_MODE_FLAG);

  return index === -1 ? undefined : index;
}
