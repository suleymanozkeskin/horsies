---
title: First Durable Function
summary: Define a durable function that runs a task, waits for a signal or a time limit, and runs a second task, then run it on a worker and signal it.
related: [getting-started, first-graph, running-a-worker, ../../concepts/workflows/workflow-semantics]
tags: [typescript, quick start, durable function, signal, workflow, tutorial]
---

# First Durable Function

A durable function is a workflow that you write as an `async` function. The body runs tasks, waits and branches with ordinary code. The run suspends at a wait and resumes at a later wake-up. Every call on the context is recorded and replayed.

This page builds a signup. The function creates an account, waits at most two days for a confirmation signal, and sends a welcome message. The page assumes the setup of [Getting Started](/perennial/typescript/quick-start/getting-started/). Use a new folder with the setup of Getting Started, and stop the worker of the last page with Ctrl+C: this page writes its own `workflow.ts`, `app.ts` and `producer.ts`.

## 1. Define the Signal, the Tasks and the Function

`workflow.ts`:

```ts title="workflow.ts"
import {
  defineDurableFunction,
  defineError,
  defineSignal,
  defineTask,
  Definitions,
  Duration,
  err,
  h,
  implement,
  ok,
  RunDeadline,
  type TaskResult,
  type WorkflowResult,
} from "perennial-engine";

export const emailConfirmed = defineSignal({
  name: "email_confirmed",
  payload: h.object({ token: h.string() }),
  bufferLimit: 10,
  matchKey: "REQUIRED",
});

export const SignupExpired = defineError("SIGNUP_EXPIRED", h.object({ userId: h.string() }));
export type SignupExpired = h.infer<typeof SignupExpired>;

export const createAccount = defineTask({
  name: "create_account",
  input: h.object({ userId: h.string(), email: h.string() }),
  output: h.object({ userId: h.string() }),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
});

export const createAccountBody = implement(createAccount, async (_attempt, input): Promise<TaskResult<{ userId: string }>> => {
  return ok({ userId: input.userId });
});

export const sendWelcome = defineTask({
  name: "send_welcome",
  input: h.object({ userId: h.string(), email: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(15),
});

export const sendWelcomeBody = implement(sendWelcome, async (_attempt, input): Promise<TaskResult<string>> => {
  return ok(`welcome-${input.userId}`);
});

export const signup = defineDurableFunction({
  name: "signup",
  version: 1,
  input: h.object({ userId: h.string(), email: h.string() }),
  output: h.object({ userId: h.string(), welcomeId: h.string() }),
  errors: [SignupExpired],
  execution: "SHARED_ASYNC",
  deadline: RunDeadline.after(Duration.days(3)),
  signals: [emailConfirmed],
});

const CONFIRM_WINDOW = Duration.days(2);

export const signupBody = implement(
  signup,
  async (ctx, input): Promise<WorkflowResult<{ userId: string; welcomeId: string }, SignupExpired>> => {
    const account = await ctx.runStep(createAccount, input);

    if (account.kind !== "COMPLETED") return account;

    const confirmation = await ctx.wait(emailConfirmed.arrival({ matchKey: input.userId }), {
      until: CONFIRM_WINDOW,
    });

    if (confirmation.kind === "TIME_REACHED") return err(SignupExpired({ userId: account.value.userId }));

    const welcome = await ctx.runStep(sendWelcome, { userId: account.value.userId, email: input.email });

    if (welcome.kind !== "COMPLETED") return welcome;

    return ok({ userId: account.value.userId, welcomeId: welcome.value });
  },
);

export const definitions = Definitions({
  tasks: [createAccountBody, sendWelcomeBody],
  workflows: [signupBody],
});
```

- `defineDurableFunction` takes six required fields: `name`, `version`, `input`, `output`, `execution` and `deadline`. The deadline is `RunDeadline.after(duration)` or `RunDeadline.NO_DEADLINE`. `version` is from 1 to 32,767.
- `signals: [emailConfirmed]` declares the signals that the function receives. `defineSignal({ name, payload, bufferLimit, matchKey })` declares a signal. `bufferLimit` is from 1 to 10,000. `matchKey: "REQUIRED"` says that each send and each wait gives a match key: the type refuses a call with none.
- `defineError("SIGNUP_EXPIRED", schema)` declares an error. `errors: [SignupExpired]` lists the errors of the function. `WorkflowResult<Output, SignupExpired>` is the contract of the run: a value, or the declared error.
- `ctx.runStep(task, input)` runs a task as a step and waits for its end. It returns `COMPLETED` with the value, a declared error of the task, or `NOT_COMPLETED`. The function returns a `NOT_COMPLETED` as it is. The run then ends as failed, and the step is the cause.
- `ctx.wait(emailConfirmed.arrival({ matchKey }), { until })` waits for the first of two events: a signal with the match key, or two days. It returns `SIGNAL_RECEIVED` or `TIME_REACHED`.
- Every call on the context is recorded and replayed. The body reads no clock, randomness, file, network or database directly. Put such work in a task, or read it through the context (`await ctx.now()`). `perennial check` scans the body for direct reads.

## 2. Build the App

`app.ts`:

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions } from "./workflow.ts";

export function buildApp() {
  return Perennial.create(definitions, {
    database: { url: process.env["DATABASE_URL"] ?? "" },
    worker: {
      name: "docs-worker",
      sharedAsync: { count: 1, seatsPerProcess: 8, maxDrainTime: Duration.seconds(30) },
      workflows: { wakeUpCrashLimit: 3 },
    },
  });
}

export { definitions };
```

```bash
npx perennial check app.ts:buildApp
npx perennial worker app.ts:buildApp
```

```text
check passed: 3 definitions, 0 builders
[DEFAULT] queue (task create_account): default (priority 50)
[DEFAULT] retry (task create_account): none (at most one attempt)
[DEFAULT] retention (task create_account): 7 days
[DEFAULT] cancel_grace (task create_account): 5 s
[DEFAULT] output_limit (task create_account): 1 GiB
[DEFAULT] queue (task send_welcome): default (priority 50)
[DEFAULT] retry (task send_welcome): none (at most one attempt)
[DEFAULT] retention (task send_welcome): 7 days
[DEFAULT] cancel_grace (task send_welcome): 5 s
[DEFAULT] output_limit (task send_welcome): 1 GiB
[DEFAULT] queue (workflow signup version 1): default (priority 50)
[DEFAULT] retention (workflow signup version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
```

## 3. Start the Run and Send the Signal

`producer.ts`:

```ts title="producer.ts"
import { Duration, Perennial } from "perennial-engine";

import { definitions, emailConfirmed, signup } from "./workflow.ts";

const created = Perennial.create(definitions, { database: { url: process.env["DATABASE_URL"] ?? "" } });

if (created.kind !== "OK") {
  throw new Error(`invalid Perennial config: ${JSON.stringify(created.error.problems)}`);
}

const app = created.value;

try {
  const started = await app.start(signup, { userId: "u-1", email: "ada@example.test" });

  switch (started.kind) {
    case "STARTED": {
      const signaled = await app.signal(started.run, emailConfirmed, { token: "t-1" }, { matchKey: "u-1" });

      switch (signaled.kind) {
        case "SIGNALED":
          break;
        case "NOT_SIGNALED":
          throw new Error(`signal refused (${signaled.reason.code}): ${signaled.reason.detail}`);
        case "MAYBE_SIGNALED":
          throw new Error(`signal outcome unknown (${signaled.reason.code})`);
        default:
          signaled satisfies never;
      }

      const result = await app.wait(started.run, { maxWait: Duration.seconds(30) });

      switch (result.kind) {
        case "COMPLETED":
          console.log(result.value.welcomeId);
          break;
        case "SIGNUP_EXPIRED":
          throw new Error(`signup of ${result.userId} expired`);
        case "NOT_COMPLETED":
          throw new Error(`the signup did not complete (${result.reason.code}): ${result.reason.detail}`);
        case "STILL_OPEN":
          throw new Error(`the signup is still open: ${result.state}`);
        case "NOT_READ":
          throw new Error(`wait refused (${result.reason.code}): ${result.reason.detail}`);
        default:
          result satisfies never;
      }

      break;
    }
    case "NOT_STARTED":
      throw new Error(`start refused (${started.reason.code}): ${started.reason.detail}`);
    case "MAYBE_STARTED":
      throw new Error(`start outcome unknown (${started.reason.code}): run ${started.run.id.toText()} may exist`);
    default:
      started satisfies never;
  }
} finally {
  await app.close();
}
```

```bash
bun producer.ts
```

```text
welcome-u-1
```

- `app.start` starts the run of a durable function or a graph.
- `app.signal(run, emailConfirmed, payload, { matchKey: "u-1" })` writes the signal to the run. `matchKey` selects the wait that takes the signal: `arrival({ matchKey: "u-1" })`.
- `app.wait` returns the declared error of the function as itself: `SIGNUP_EXPIRED` is a case of the `switch`, with the fields of the error beside `kind`.
- A signal with a reply schema is answered with `ctx.reply`. The sender reads the answer with `app.waitReply`.

## Next Steps

- [Running a Worker](/perennial/typescript/quick-start/running-a-worker/): the child processes of a worker.
- [Durable Functions](/perennial/typescript/concepts/workflows/durable-functions/): every call of a body, and the rules of a replay.
- [Signals](/perennial/typescript/concepts/workflows/signals/): match keys, dedup keys and replies.
- [Web UI Mount](/perennial/typescript/monitoring/web-ui-mount/): see your runs in a browser.
- [Deploy Checklist](/perennial/operations/deploy-checklist/): the settings to check before production.
- [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/): states and rules of a workflow run.
