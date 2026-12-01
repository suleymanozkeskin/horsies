// The end of the resources of one test: a list of named steps that all run, in order, also when a step before them
// throws. A step that a throw skipped would leave its resource open: the row session of a suite is a TCP socket, and
// `node --test` does not end a process that has an open socket (`bun test` ends it), so one skipped close keeps the
// layer process alive until the watchdog of the runner kills it.
//
// Each step bounds its own wait (a stop, a close, a drop); the teardown adds no wait of its own.

/** One step of a teardown: what it ends, and the call that ends it. */
export type TeardownStep = { readonly subject: string; readonly run: () => Promise<void> };

/** A step that threw: its subject and the thrown value. */
export type TeardownFailure = { readonly subject: string; readonly cause: unknown };

/**
 * Run every step of `steps` in order. A step that throws does not stop the steps after it. The failures, in step
 * order; an empty list when every step returned. Effects: those of the steps. Never throws.
 */
export async function runTeardown(steps: readonly TeardownStep[]): Promise<readonly TeardownFailure[]> {
  const failures: TeardownFailure[] = [];

  for (const step of steps) {
    try {
      await step.run();
    } catch (cause) {
      failures.push({ subject: step.subject, cause });
    }
  }

  return failures;
}

/** The text of `failures`, one line per failed step, for a failure message. Pure. */
export function teardownFailureText(failures: readonly TeardownFailure[]): string {
  return failures.map((failure) => `${failure.subject}: ${causeText(failure.cause)}`).join("\n");
}

/** How a call ended: it returned, or it threw `cause`. */
export type Settled = { readonly kind: "returned" } | { readonly kind: "threw"; readonly cause: unknown };

/** Wait for `call` and give how it ended. Never throws. */
export async function settle(call: Promise<void>): Promise<Settled> {
  try {
    await call;

    return { kind: "returned" };
  } catch (cause) {
    return { kind: "threw", cause };
  }
}

/**
 * Run `body`, then `end` in every case. A body failure stays the failure of `test` and the failures of the end are
 * written after it to stderr; end failures alone fail with their text. Effects: those of `body` and `end`, and stderr.
 */
export async function runThenEnd(test: string, body: () => Promise<void>, end: () => Promise<readonly TeardownFailure[]>): Promise<void> {
  const ran = await settle(body());
  const failures = await end();

  switch (ran.kind) {
    case "returned":
      if (failures.length > 0) {
        throw new Error(`${test}: the end of the test failed:\n${teardownFailureText(failures)}`);
      }

      return;
    case "threw":
      if (failures.length > 0) {
        process.stderr.write(`${test}: the end of the test also failed:\n${teardownFailureText(failures)}\n`);
      }

      throw ran.cause;
  }
}

/** The text of a thrown value. Pure. */
function causeText(cause: unknown): string {
  return cause instanceof Error ? `${cause.name}: ${cause.message}` : String(cause);
}
