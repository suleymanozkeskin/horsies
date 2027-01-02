# Tasks

A task is a definition (`defineTask`) with a name, a typed input, a typed output and a list of declared errors.
Its body is an `async` function that you give with `implement`.
Every call that sends, reads or waits gives its outcome as a value. No call throws for an expected failure.
A defect of the program throws `PerennialDefect`.

All names import from the top level: `import { ... } from "perennial-engine"`.
Open this page for: task definitions, execution modes, retry, sends, waits, lost replies, reruns, caller transactions.
For graphs and durable functions, open `workflows.md`. For the app, worker and checks, open `configs.md`.

An import names each name once per page. Later blocks of a page use the names of the blocks above them.

## Define a task

A type does not exist at run time, so a definition carries run-time schemas built with `h`.
`h.infer<typeof X>` is the type of the schema (or of the error definition) `X`: write each type once.

```ts
import { Duration, Queue, Retention, Retry, defineError, defineTask, err, h, implement, ok } from "perennial-engine";
import type { TaskResult } from "perennial-engine";

const ChargeInput = h.object({ account: h.string(), cents: h.int() });
type ChargeInput = h.infer<typeof ChargeInput>;

const Receipt = h.object({ receiptId: h.string() });
type Receipt = h.infer<typeof Receipt>;

const CardDeclined = defineError("CARD_DECLINED", h.object({ declineCode: h.string() }));
type CardDeclined = h.infer<typeof CardDeclined>;

const PAYMENTS = Queue("payments", { priority: 10 });

const chargeCard = defineTask({
  name: "charge_card",
  input: ChargeInput,
  output: Receipt,
  errors: [CardDeclined],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  queue: PAYMENTS,
  retry: Retry.none(),
  retention: Retention.days(30),
});

const chargeCardBody = implement(chargeCard, async (attempt, input): Promise<TaskResult<Receipt, CardDeclined>> => {
  if (input.cents <= 0) {
    return err(CardDeclined({ declineCode: "AMOUNT_NOT_POSITIVE" }));
  }

  return ok({ receiptId: `rcpt-${attempt.operationKey.slice(0, 8)}` });
});
```

Rules of a definition:

- A body takes exactly `(attempt, input)`: one typed input value.
- Write the return type of the body: `Promise<TaskResult<O, E>>`. `O` is the output. `E` is the union of the declared errors. Leave `E` out when there are none.
  With the written type, a declared error that the task does not list fails the type check on that line.
- A body returns `ok(value)` or `err(declaredError)`. It does not throw for an expected failure.
  A body that throws ends the attempt with `UNHANDLED_EXCEPTION`. A statement of a database step that the database refuses for a cause that does not pass (for example a missing right) gives this code too, when the body does not catch it. Read the text of the error before you add the code to a retry policy: such a cause stays, and the body can have run.
  When the client, not the body, ends the attempt, the code names why: `ATTEMPT_LOST_BEFORE_BODY_START` (no body ran), `ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED` (the child process ended while the body ran; the body may have run in part), `ATTEMPT_LOST_AFTER_BODY_RETURNED` (the result was lost after the return), `RESULT_ENCODE_RAISED` (the encode of the returned value threw) and `ATTEMPT_LOST_CLIENT_DEFECT` (a defect of the client). The first two are in `PROCESS_LOSS_CODES`. An attempt retries only when the retry policy lists its code.
- A returned value belongs to Perennial until the end of the run is stored. Other code must not change it: a large value is encoded in pieces, and other code of the process runs between them. Return a copy when other code keeps the object.
- A declared error comes from `defineError(code, dataSchema?)`. Call the definition to make a value: `CardDeclined({ declineCode: "X" })`.
  The value has `kind` (its code) and its data fields beside it. Match it by `kind`.
  The code starts with `A-Z` and then uses `A-Z`, `0-9` and `_` (1 to 64 bytes). A built-in code, `WORKFLOW_STOPPED`, another end code of a run (such as `CANCELLED_BY_RUN`), an outcome kind, or a reason name or code is refused by `check` (`ERROR_CODE_RESERVED`).
  The data schema has no field named `kind`: `check` refuses it (`ERROR_DATA_MEMBER_RESERVED`).
- Required: `name`, `input`, `output`, `execution`, `timeout`.
  Defaults: `queue: Queue.DEFAULT`, `retry: Retry.none()` (at most one attempt), retention from `Definitions` (7 days), `cancelGrace` 5 s, `outputLimit` 1 GiB.
  Bounds: `timeout` 1 s to 49.7 days. `maxAttempts` 2 to 32,767. `jitterPct` 0 to 100.
  One attempt stores at most 1 GiB of live output by default. Each chunk counts its bytes and 112 more. The output is cut there, and the body goes on. `outputLimit` sets another limit: `OutputLimit.atMostBytes(bytes)` or `OutputLimit.UNLIMITED`.
- A task has no end hook. For work that follows each end of a task, see "End hooks" in `workflows.md`.
- A name is unique in the app (`TASK_NAME_REPEATED`). Never change the name or the code of a stored declared error: stored runs keep them.
- Wire schemas (`h`): each kind has one value type and one stored form. A value that does not fit its schema is refused at the call (`INPUT_REFUSED`).
  An object member that the schema does not name is refused too, at a send and at a read. The type check accepts such an object when it is not a literal: build the input with exactly the fields of the schema.
  `h.optional(value)`, `h.array(item)`, `h.object({...})`, `h.enumOf([...])`, `h.intEnumOf([1, 3])`, `h.map(value)` and `h.nodeOutcome(definition)` (see `workflows.md`) build on the kinds below.
- Change a stored type with care. Add a field with `h.optional`, and deploy the workers before the producers: a build refuses a stored value that has a field its schema does not have, and the run then ends `STORED_INPUT_UNREADABLE`.
  To remove, rename or retype a field, declare a new task name or a new workflow version, and keep the old one until its runs have ended.

| Schema | Value | Stored form |
|---|---|---|
| `h.string()`, `h.bool()`, `h.none()` | `string`, `boolean`, `null` | JSON string, boolean, null |
| `h.int()` | `number` (safe integer, -2^53 + 1 to 2^53 - 1) | JSON integer; `7.0` and `1e2` are refused |
| `h.int64()` | `bigint` (-2^63 to 2^63 - 1) | JSON integer |
| `h.float()` | `number` | JSON number |
| `h.instant()` | `Instant` (microseconds; `Instant.fromDate(date)`, `instant.toDate()`) | `YYYY-MM-DDTHH:MM:SS[.ffffff]Z` |
| `h.plainDate()`, `h.plainTime()`, `h.plainDateTime()` | `{ year, month, day }`, `{ hour, minute, second, microsecond }`, `{ date, time }` | `YYYY-MM-DD`, `HH:MM:SS[.ffffff]`, `<date>T<time>`; no offset |
| `h.bytes()` | `Uint8Array` | padded base64 text |
| `h.uuid()` | `Uuid` (text) | hyphenated, lower case |
| `h.decimal()` | `Decimal` (the exact text, `1.10` stays `1.10`) | the text |
| `h.json()` | `JsonValue` (`bigint` above 2^53) | strict JSON |
| `h.map(value)` | `ReadonlyMap<string, V>`; entry order is kept | JSON object |

- Define a schema one time, at the top of a module and not in a body: the first read under a schema makes a plan of it.
- `h.date()` does not exist. A `Date` holds milliseconds, so it is not a schema value: use `h.instant()`.
- Each time that a call gives (`sentAt`, `endedAt`, `at`, `fireTime`) is an `Instant`, never a `Date`. `a < b` compares two instants and `a.equals(b)` tests for the same time; `===` compares the objects. Take a difference with `a.epochMicroseconds - b.epochMicroseconds` (a `bigint`). `instanceof Date` is false for a fact.
- A repeated key in stored JSON is refused when the value is read.
- `h.union([A, B])` is one of two or more records (`h.object`, or `h.recursive` of an object). A required `h.enumOf(["x"])` field with different values, or required field names that the other member does not take, tell them apart (`RECORD_UNION_MEMBERS_OVERLAP`). The stored form is the fields of the member, with no tag. There is no union of other kinds.
- `h.recursive<T>(name, (self) => schema)` is a schema that holds itself. A written value has at most 200 JSON levels.

List the implementation of every task in `Definitions` (see `configs.md`). A send of a task that no worker registered gives `NOT_SENT` with the `DEPLOY_ERROR` code `TASK_NOT_REGISTERED`.

## Execution modes

`execution` is one required word. A TypeScript body is always `async`, so the word names the seat too. A workflow that declares `execution: "SHARED_THREAD"` is refused (`EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`).

| `execution` | Where it runs |
|---|---|
| `"SHARED_ASYNC"` | An async seat of a shared child process. Many runs share one event loop. |
| `"ISOLATED"` | In a child process that runs one attempt at a time. The process stays for the next attempt, and so does its global state. `recycleAfterCount` 1 on the isolated group gives each attempt a new process. |
| `"SHARED_THREAD"` | A worker-thread seat of a shared child process. A thread cannot be cancelled: it takes no `cancelGrace` or `onStopRequest`. |

A task needs the group of its execution mode, or isolated children, which also serve the shared modes. A worker with neither is refused (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`).
See `configs.md`, `Worker and execution modes`.

```ts
const resizeImage = defineTask({
  name: "resize_image",
  input: ChargeInput,
  output: h.int(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(60),
});

const renderReport = defineTask({
  name: "render_report",
  input: ChargeInput,
  output: h.int(),
  execution: "ISOLATED",
  timeout: Duration.minutes(10),
  cancelGrace: Duration.seconds(20),
  onStopRequest: "KILL_AFTER_GRACE",
});

const resizeImageBody = implement(resizeImage, async (_attempt, input): Promise<TaskResult<number>> => ok(input.cents * 2));
const renderReportBody = implement(renderReport, async (_attempt, input): Promise<TaskResult<number>> => ok(input.cents));
```

- Shared async: do not block the event loop. A body that blocks it ends with `TASK_BLOCKED_EVENT_LOOP`, and its neighbours may be lost (`NEIGHBOUR_BLOCKED_LOOP`).
  An async attempt ends only after the timers that its body started end. Clear an interval before you return: a timer that still runs after `cancelGrace` is cleared, and the child process is replaced. A timer with the mark of `unref()` does not hold the attempt (`pg`: `new Pool({ allowExitOnIdle: true })`).
  A cancel, the timeout and a drain first give a stop request (`attempt.stopRequest()`), and the body runs on. `attempt.stopSignal` is an `AbortSignal` that aborts at the first stop request: give it to `fetch`, to the `setTimeout` of `node:timers/promises` (a `Retry-After`) and to each other call that takes a signal. The call rejects with an `AbortError`: catch it and return `attempt.stopRequest()` when its kind is `STOP_REQUESTED`. At a drain no grace runs: the worker waits for the body up to `shutdownWaitLimit`.
  JavaScript cannot stop a running body: call `attempt.stopRequest()` between the steps of a long body, and give `attempt.stopSignal` to its calls. A body that goes on after its `timeout` and its `cancelGrace` ends `TASK_TIMEOUT` when it settles, or `TASK_STUCK` when its child process is killed. After a cancel the run ends cancelled at that moment, not before. A retry never starts beside the body. To retry after a timeout, list both codes; the retry of a stuck attempt runs in an isolated child.
- Shared thread: the body runs on a worker thread of a shared child process. A body that blocks its thread holds only its seat. A thread cannot be cancelled and it takes no `cancelGrace` or `onStopRequest`.
  A body past its `timeout` ends `TASK_TIMEOUT` when it returns, or `TASK_STUCK` when its child process is killed.
  A body that returned, and whose result Perennial could not encode and send in time, ends `TASK_STUCK_AFTER_RETURN`. No timeout code retries it: name this code only for a body that can run twice.
- Isolated: the process is the boundary. `cancelGrace` after a cancel it is killed (`"KILL_AFTER_GRACE"`, the default),
  or it is left to the body (`"LEAVE_TO_BODY"`): the body checks `attempt.stopRequest()` in its loop, or uses `attempt.stopSignal`. `check` lists a body that never does (`STOP_REQUEST_NOT_READ`, a finding). Only an isolated task names `onStopRequest`. Its timeout is a stop request too: a body that goes on is killed after `cancelGrace` (5 s with `"LEAVE_TO_BODY"`).
- A shared child that dies with two or more runs in it and no known culprit ends each attempt in it with `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` (a member of `PROCESS_LOSS_CODES`). With one run in it, the attempt ends with `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` when the child ran nothing before, and else with `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED`. A child that ends at a defect of Perennial before any body began in it ends each run in it `ATTEMPT_LOST_SEAT_DEFECT`, and blames none. After a body began, such an end counts as a death of the child, because the body can have caused it. `PROCESS_LOSS_CODES` holds the `ATTEMPT_LOST_...` codes of this rule, and not `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`.
  A run whose retry policy lists the code runs again alone in an isolated child. After a crash, each shared task with a run in the child is tested alone. A task that crashes alone, blocks its loop or does not stop runs alone until 100 attempts end without a crash or `app.tasks.shareAgain`. `Definitions({ cluster: { suspectedTasks: "KEEP_SHARED" } })` turns this off. See `monitoring.md`. After a crash, a retry and the next wake-up of a workflow run in an isolated child. A worker with shared groups only starts one isolated child for this work, in the place of one shared seat. With `isolated: { count: 1 }` every shared seat stays for the other runs.
  With the default `Retry.none()` the run ends failed.

## Retry

`Retry.none()` is the default: at most one attempt. A retry policy names the failures that start a new attempt. A policy that names no code is a check problem (`RETRY_POLICY_HAS_NO_CODES`).

```ts
import { PROCESS_LOSS_CODES } from "perennial-engine";

const FLAKY_NETWORK = Retry.exponential({
  maxAttempts: 4,
  base: Duration.seconds(2),
  maxDelay: Duration.minutes(1),
  jitterPct: 20,
  on: [CardDeclined, ...PROCESS_LOSS_CODES],
});

const STEADY = Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(5), on: [CardDeclined] });
```

- `maxAttempts` counts every attempt. The delay before attempt `n` is `min(base * 2^(n-2), maxDelay)`, moved by up to `jitterPct` percent. The delay never exceeds `maxDelay`, with its jitter too. A delay and a maximum delay are at least 1 second.
- `on` lists declared errors of this task and built-in codes. `PROCESS_LOSS_CODES` are the codes of a lost process that the attempt did not cause. `TIMEOUT_CODES` are `TASK_TIMEOUT` and `TASK_STUCK`: a body that does not stop after its timeout ends with the second one, so write `on: [...TIMEOUT_CODES]` to retry after every timeout.
- `ATTEMPT_LOST_NOT_HELD_BY_WORKER` is not in `PROCESS_LOSS_CODES`: the body has normally run to its end, and a failover of the database lost only the record of it. Name the code in `on` only when a second run of finished work is right.
- `UNHANDLED_FAILED_OUTCOME` and `FAILED_OUTCOME_RETURNED` retry only when listed. `UNHANDLED_MAYBE_OUTCOME` never retries: the type of `on` refuses it, and `create` refuses a policy that names it. The same holds for `STORED_INPUT_UNREADABLE`, `TASK_RUN_RECORD_UNREADABLE`, `TASK_RUN_BEGIN_REFUSED`, `RESULT_TOO_LARGE`, `STEP_INPUT_REFUSED`, `RUN_LIMIT_FULL`, `CHILD_DEPTH_LIMIT_REACHED` and `SIGNAL_WAIT_TIMED_OUT`.
- `attempt.operationKey` is the same in every attempt of the run and in every rerun of it. Pass it to an outside system as its idempotency key: the system then does one effect for the run and all its reruns.
- `attempt.fencingToken` grows with every attempt. Pass it only to a store that refuses a lower token. After a database failover that lost the begin of an attempt (asynchronous replication), two runs of the body can have one token: the operation key still names one operation.

### When a Worker Is Lost

- **By default a body does not run again when its process is lost.** With `Retry.none()`, the run ends as failed. Perennial cannot know whether the body already had its outside effect, so it repeats nothing by itself.
- This holds for a worker that dies or is killed (a crash, a lost machine, a deploy without a drain), a body that still runs at the end of the drain, a lost child process, and a database outage that stops the worker.
- To run again, name `PROCESS_LOSS_CODES` in the policy, and pass `attempt.operationKey` to each outside system as its idempotency key. Without such a key the effect can happen twice: ask the user before you add the codes.
- A deploy without a drain fails the running attempts, unless their policy names the codes. Stop a worker with `SIGTERM` or `app.ops.drainWorker(workerId, { reason })`: it waits for its running bodies up to `shutdownWaitLimit` (25 s). systemd with `KillMode=control-group` (the default) and Heroku send `SIGTERM` to each process of the worker: the child processes go on, and the worker drains them. A process that a body started itself ends at once, unless it handles the signal. Give the supervisor a longer stop time than `shutdownWaitLimit`: 30 s with the default. See `configs.md`.
- Each code, and when it comes: https://suleymanozkeskin.github.io/perennial/tasks/retry-policy/#when-a-worker-is-lost .

## Queues, priority, retention, run limits

```ts
import { Cap, RunLimit } from "perennial-engine";

const BULK = Queue("bulk", { priority: 80, cap: Cap.atMost(20) });

const PER_ACCOUNT = RunLimit("per_account", { initialMaxOpen: 2, whenFull: "WAIT" });

const syncAccount = defineTask({
  name: "sync_account",
  input: ChargeInput,
  output: h.none(),
  execution: "SHARED_ASYNC",
  timeout: Duration.minutes(2),
  queue: BULK,
  runLimit: PER_ACCOUNT.perKey({ field: "account" }),
});
```

- `Queue(name, { priority: 1..100 })`: 1 is the highest. `Cap.atMost(n)` bounds the work claimed or running at once on the queue. `Cap.UNLIMITED` is the default.
- `Retention.days(n)` (1 to 18,250) or `Retention.forever()` sets how long an ended run is kept. `Definitions({ defaultRetention })` sets the default.
- A `RunLimit` bounds the open runs under one name. `whenFull: "WAIT"` queues the run in arrival order (bounded by its deadline).
  A workflow with a `WAIT` run limit takes a finite deadline (`LIMITED_WORKFLOW_WITHOUT_DEADLINE`).
  `"REFUSE"`: a send at a full limit gives `NOT_SENT` with `RUN_LIMIT_FULL` and writes nothing. A send with a delay, and a send of `tx.now`, is written also at a full limit: its run takes its place when it arrives, and at a full limit it then ends cancelled with `REFUSED_BY_RUN_LIMIT`.
  `perKey({ field })` limits per key: the value of that top-level field of the input, a text or an integer. `perCreatingRun()` limits per creating run (the run whose body makes the call). Runs that no run makes (a call of the app, a fire of a schedule, a rerun) count together, as one creating run.
  `placeReuseDelay` keeps a place closed for a time. `PlaceReuseDelay.fromTake(d)` is a rate, from the start of one run to the start of the next: a run longer than the delay is followed at once. `PlaceReuseDelay.fromEnd(d)` is a gap, from the end of one run to the start of the next, also after a crash or a timeout. Do not sleep in the body for a gap.
- Change the live bound with `app.limits.setMaxOpen(...)`. See `monitoring.md`.

## The attempt

The first argument of a body is the attempt.

| Member | Meaning |
|---|---|
| `attempt.operationKey` | The same in every attempt of the run and in every rerun of it. The idempotency key for outside systems. |
| `attempt.fencingToken` | Strictly grows per attempt. |
| `attempt.number`, `attempt.runId`, `attempt.worker` | The 1-based attempt number and the run id. `attempt.worker` gives the worker id, or `RAN_ON_TEST_RUNTIME` on the test runtime. |
| `attempt.origin` | What made this run (`SENT_BY_CALLER`, `SCHEDULED_FIRE`, `SENT_BY_RUN`, `RERUN_OF`, `END_HOOK_OF`). |
| `attempt.rootOrigin` | The origin of the root run of the run tree of this attempt. A rerun starts a new tree: every attempt in it reads `RERUN_OF` with the direct source of the rerun. |
| `attempt.app` | The calls that a body may make. They never wait for another run. A call that writes commits only while the attempt holds its claim: after that it gives `ATTEMPT_LOST_CLAIM`, and nothing was written. |
| `attempt.output` | Live output chunks (`await attempt.output.write(bytes)`, a `Uint8Array` of 1 to 65,536 bytes; another size is a defect). |
| `attempt.publish(declaration, value)` | Publish a named value that readers see (see below). It gives no outcome. |
| `attempt.readPublished(declaration)` | Reads the latest value that this run published, also from an earlier attempt: `PUBLISHED` (`value`), `NOT_PUBLISHED_YET` or `NOT_READ`. |
| `attempt.stopRequest()` | `STOP_REQUESTED` or `NO_STOP_REQUEST`. |
| `attempt.stopSignal` | An `AbortSignal` that aborts at the first stop request. |

A body that sees a stop request returns the `STOP_REQUESTED` outcome that it got. A cancel ends the run cancelled.
A drain (`WORKER_DRAINING`) releases the attempt with no failure and no retry.

```ts
import { definePublishedValue } from "perennial-engine";

const PROGRESS = definePublishedValue({ name: "progress", value: h.int() });

const importRows = defineTask({
  name: "import_rows",
  input: ChargeInput,
  output: h.int(),
  execution: "ISOLATED",
  timeout: Duration.minutes(30),
  onStopRequest: "LEAVE_TO_BODY",
  published: [PROGRESS],
});

const importRowsBody = implement(importRows, async (attempt, input): Promise<TaskResult<number>> => {
  for (let row = 0; row < input.cents; row += 1) {
    const stop = attempt.stopRequest();

    if (stop.kind === "STOP_REQUESTED") {
      return stop;
    }

    await attempt.publish(PROGRESS, row);
    await attempt.output.write(new TextEncoder().encode(`row ${row}\n`));
  }

  return ok(input.cents);
});
```

A task that uses a published value lists it in `published: [...]`.
Read the latest value with `app.published(run, PROGRESS)` or wait for a newer one with `app.waitPublished(...)`: `SEEN` (`value`, `token`), `NO_NEW_VALUE_YET` (the run is open: wait again), `NO_MORE_VALUES` (`end`; the run ended: stop) or `NOT_READ` (`reason`).

## Send a task

`app.send(task, input, options?)` writes a run. It gives one of three facts: it happened, it did not happen, or it may have happened.
Match the outcome with a `switch` on `kind`. The `default` arm with `satisfies never` makes the type checker prove that every outcome is handled.

```ts
import type { Perennial } from "perennial-engine";

async function sendCharge(app: Perennial): Promise<string> {
  const sent = await app.send(chargeCard, { account: "a-1", cents: 500 });

  switch (sent.kind) {
    case "SENT":
      return sent.run.id.toText();
    case "NOT_SENT":
      return `not sent: ${sent.reason.code} (retry: ${sent.reason.retry})`;
    case "MAYBE_SENT":
      return `lost reply, repair with app.repeat: ${sent.reason.code}`;
    default:
      return sent satisfies never;
  }
}
```

- `SENT` (`run`): the run is committed. `run` is a typed `TaskRunRef`.
- `NOT_SENT` (`reason`): nothing was written, and nothing will be. `reason.code` names the cause. `reason.retry` says what must change before a second try works.
- `MAYBE_SENT` (`run`, `reason`): the reply was lost, or Perennial ended its work on the call before it had the answer (`reason.why`). The write may have committed. Never call `send` again. See `Lost replies`.
- Options: `delay: Duration | Date | Instant`, `startBy: FirstAttempt(time)` or `EveryAttempt(time)`, `priority`, `retention`, `queue`.
  `retention` must be one that a registered definition uses. Another one gives `NOT_SENT` with the deploy error `RETENTION_CLASS_NOT_REGISTERED`.
- A call of the app repeats a lost write and retries a passing fault inside the call, within `giveUpAfter` (5 s by default), always with the same run id.
  Only after that does it give `MAYBE_...`, or `NOT_...` for the passing fault. A call of `attempt.app` is one try: it gives the `NOT_...` or the `MAYBE_...` at once. Repair its `MAYBE_...` with `attempt.app.repeat(maybe)`.

### Keyed send: one run per key

```ts
import { Once } from "perennial-engine";

async function sendChargeOnce(app: Perennial, orderId: string): Promise<string> {
  const key = Once(`charge-${orderId}`, { keep: Duration.days(1) });
  const sent = await app.sendKeyed(chargeCard, { account: orderId, cents: 500 }, { key });

  switch (sent.kind) {
    case "SENT":
      return `sent: ${sent.run.id.toText()}`;
    case "ALREADY_SENT":
      return `an earlier, equal send made it: ${sent.run.id.toText()}`;
    case "KEY_CONFLICT":
      return `key names another request: ${sent.run.id.toText()}`;
    case "NOT_SENT":
      return `not sent: ${sent.reason.code}`;
    case "MAYBE_KEYED_SENT":
      return "call the same sendKeyed again: a key makes it safe";
    default:
      return sent satisfies never;
  }
}
```

- While the run is open, and for `keep` after it ends, the same request gives the existing run: `ALREADY_SENT`.
  Another request with the same key gives `KEY_CONFLICT`. `Once.forever(key)` keeps the key with no end.
- The window of `keep` starts at each end of the run, also when the run failed, was cancelled or passed its deadline. Inside it no new run starts: the same request gives the ended run (`ALREADY_SENT`), and another request gives `KEY_CONFLICT`. `ALREADY_SENT` does not say that the run has ended: read it with `app.runForKey(task, "key-text")`.
- Choose the key by what it names:
  - One request, for example an idempotency header or the id of an event. Set `keep` to the time in which a repeat can come. The repeat gets the run of the first call, also a failed one.
  - A thing that your code may try again after a failure, for example an invitation. Put a round into the key: ``Once(`invite-${id}-${round}`, { keep: length })``. Store `round` with the thing, and raise it for each new try. A repeat in one round gives the run of that round.
  - "One open run at a time": `Once(key, { keep: Duration.seconds(0) })`. Each end of the run frees the key, also a completed one.
- `app.rerun(run, { reason })` makes a new run of a failed one, also inside the window. The key still names the first run.
- A key belongs to one definition name. A request is the input and the options (delay, start bound or deadline, priority, retention, queue): another option under the key is another request. Give a delay or a start bound as a `Duration`, not as a `Date` that the code computes again.
- A repeat that the library makes inside one call, after a lost reply, is the same call with the same run id: it answers
  `SENT`.
- A lost reply of a keyed send gives `MAYBE_KEYED_SENT`. Make the same call again, or call `app.repeat(maybe)`: the answer can also be `ALREADY_SENT` or `KEY_CONFLICT`.
- `app.runForKey(task, "key-text")` reads the run that a key names (`FOUND`, `NO_RUN_FOR_KEY` or `NOT_READ`).

### Batches

`app.sendBatch(task, [{ input }, ...])` writes 1 to 1,000 runs in one transaction. `sendBatchKeyed` takes items with a `key`.
The outcome is `BATCH_SENT` with `answers` (one `SENT` per item, in input order; `sendBatchKeyed`: `KEYED_BATCH_SENT`, one `SENT` or `ALREADY_SENT` per item), `MAYBE_BATCH_SENT` (`sendBatchKeyed`: `MAYBE_KEYED_BATCH_SENT`), or one `NOT_SENT` for the whole batch
(`BATCH_EMPTY` for 0 items, `COUNT_OUT_OF_RANGE` above 1,000 items): a batch commits every item or none.
These reasons name the item (`item`, from 0) that stopped the batch: `BATCH_ITEM_REFUSED` (`cause`), `BATCH_ITEM_KEY_CONFLICT` (`existing`: the run that the key names) and `BATCH_ITEM_RUN_LIMIT_FULL` (`limit`).

## Wait and read

```ts
import type { RunRefOf } from "perennial-engine";

async function waitForCharge(app: Perennial, run: RunRefOf<typeof chargeCard>): Promise<string> {
  const outcome = await app.wait(run, { maxWait: Duration.seconds(10) });

  switch (outcome.kind) {
    case "COMPLETED":
      return outcome.value.receiptId;
    case "CARD_DECLINED":
      return `declined ${outcome.declineCode}`;
    case "NOT_COMPLETED":
      switch (outcome.reason.kind) {
        case "BUILT_IN_FAILURE":
          return `perennial ended it: ${outcome.reason.code}`;
        case "CANCELLED":
          return `cancelled: ${outcome.reason.code}`;
        case "DEADLINE_PASSED":
          return `deadline passed: ${outcome.reason.code}`;
        case "FAILED_OUTCOME_RETURNED":
          return `returned a failed outcome: ${outcome.reason.code}`;
        default:
          return outcome.reason satisfies never;
      }
    case "STILL_OPEN":
      return `still open: ${outcome.state}`;
    case "NOT_READ":
      return `could not read: ${outcome.reason.code}`;
    default:
      return outcome satisfies never;
  }
}
```

- A declared error of the task comes back as itself, not wrapped: its `kind` is its code. A `case "CARD_DECLINED"` is proven by the type checker.
- `wait` reads the end of the run. `maxWait: Duration.seconds(0)` reads the current answer once.
- A `maxWait` can be the time left until a deadline (`Duration.milliseconds(deadline - performance.now())`): the client rounds a part below one microsecond up. A length that Perennial stores (a timeout, a delay, a key window) is a whole number of microseconds, else the call is refused with `DURATION_NOT_WHOLE_MICROSECONDS`.
- `STILL_OPEN` (`state`) means `maxWait` passed. It is not a failure.
- Do not wait inside a task body. `attempt.app` has no waits.
- Reads: `app.state(run)`, `app.input(run)`, `app.attempts(run)`, `app.history(run, { pageSize })` (workflow runs). See `monitoring.md`.
- A stored id: `TaskRunId.parse(text)` gives `OK` with the id or `ERR`, and `chargeCard.ref(id)` makes the typed ref for `app.wait` and the reads.
  `TaskRunRef.ofId(id)` is for a tool that has no definition: it leaves the values encoded.

## Lost replies

A reply can be lost after the commit. The outcome is then `MAYBE_SENT`, `MAYBE_STARTED`, `MAYBE_SIGNALED` or `MAYBE_RERUN`, and with a key `MAYBE_KEYED_SENT`, `MAYBE_KEYED_STARTED`, `MAYBE_KEYED_SIGNALED` or `MAYBE_KEYED_RERUN`. `reason.retry` says the repair. A command, a schedule write and a schedule fire give `MAYBE_APPLIED`, `MAYBE_SCHEDULE_CREATED` or `MAYBE_FIRED`.

| `reason.retry` | Repair |
|---|---|
| `"SAME_CALL_AGAIN"` | The call had a key (or a signal dedup key). Call it again, or call `app.repeat(maybe)`. A `signalOrStart` with a `dedupKey` takes only the same call again: `app.repeat` does not take its maybe (a type error). |
| `"ONLY_AS_REPEAT"` | The call had no key. Call `app.repeat(maybe)`. Never call `send` again: it writes a second run. |
| `"SAME_CALL_READS_THE_STATE"` | A command, a schedule write or a schedule fire. Make the same call again: its answer says which state it found (a second `pause` answers `ALREADY_IN_TARGET_STATE`). `app.repeat` does not take it. |
| `"RECONCILE_BY_IDS"` | `app.repeat`, `app.heldAnswer`, and a repeated command whose record retention removed give it: retention removed the record of the first call, so no call can tell whether it committed. The `MAYBE_COMMITTED` of `app.inTransaction` has it too: no answer to the `COMMIT` came, for example after a lost connection or a timeout of the driver. Read the runs that `reason.runIds` names (empty for a command that names no run; read the state of its target). |

```ts
async function sendAndRepair(app: Perennial, input: ChargeInput): Promise<string> {
  const sent = await app.send(chargeCard, input);

  switch (sent.kind) {
    case "SENT":
      return sent.run.id.toText();
    case "MAYBE_SENT": {
      const repaired = await app.repeat(sent);

      return repaired.kind === "SENT" ? repaired.run.id.toText() : `repair did not commit: ${repaired.kind}`;
    }
    case "NOT_SENT":
      return `not sent: ${sent.reason.code}`;
    default:
      return sent satisfies never;
  }
}
```

- While the database does not answer, `app.repeat` gives the same `MAYBE_...` again: the first call may still have written the run. Call `app.repeat` again later.
- `maybe.toText()` stores the maybe. `chargeCard.parseLostSend(text)` reads it back, typed for `app.repeat`. `chargeCard.parseLostKeyedSend(text)` reads back the text of a keyed send. Each refuses the text of the other with `TEXT_OF_ANOTHER_KIND`. `parseLostCall(text)` reads the text of any lost write that `app.repeat` takes, with encoded values.
- A body may return a failed outcome of a keyed call or a `NOT_...` outcome: the attempt then fails with `FAILED_OUTCOME_RETURNED`, and the retry policy decides.
  The `MAYBE_...` of an unkeyed call is not allowed there (a type error).
- A failed outcome that a body never looks at ends the attempt with `UNHANDLED_FAILED_OUTCOME`. A Maybe outcome that it never looks at ends it with `UNHANDLED_MAYBE_OUTCOME`.
  `ignore(outcome)` is the one deliberate discard. An expression statement that drops an outcome is a lint error of `perennial/no-dropped-result` (`eslint-plugin-perennial`). `void expr` hides it from the lint rule, never from the run-time rule.
  Write the return type of each `implement` body (`perennial/implement-return-type`).

## Cancel, rerun, commands

```ts
import { ignore } from "perennial-engine";

async function cancelThenRerun(app: Perennial, run: RunRefOf<typeof chargeCard>): Promise<string> {
  ignore(await app.cancel(run, { scope: "STOP_IF_RUNNING", reason: "customer cancelled" }));

  // A rerun needs an ended run: `APPLIED` says only that the stop was requested.
  const ended = await app.wait(run, { maxWait: Duration.seconds(30) });

  if (ended.kind === "STILL_OPEN") {
    return `not rerun: the run is still ${ended.state}`;
  }

  const rerun = await app.rerun(run, { reason: "operator retry" });

  switch (rerun.kind) {
    case "RERUN":
      return rerun.run.id.toText();
    case "NOT_RERUN":
      return `not rerun: ${rerun.reason.code}`;
    case "MAYBE_RERUN":
      return `lost reply, repair with app.repeat: ${rerun.reason.code}`;
    default:
      return rerun satisfies never;
  }
}
```

- `scope: "STOP_IF_RUNNING"` stops a running attempt (it gets a stop request). `"ONLY_IF_NOT_RUNNING"` cancels only a waiting run.
  A cancel gives `APPLIED`, `ALREADY_IN_TARGET_STATE`, `NOT_APPLIED` or `MAYBE_APPLIED`. After `MAYBE_APPLIED`, make the same command again. Its answer shows the state: `ALREADY_IN_TARGET_STATE`, or `NOT_APPLIED` with the state that the command asked for (`RUN_ALREADY_ENDED` after a cancel, `NOT_QUARANTINED` after an unblock, `SCHEDULE_WAS_REMOVED` after a remove). `app.repeat` does not take `MAYBE_APPLIED`.
- `APPLIED` for a running task says that the stop was requested, not that the run has ended. Wait for the end with `app.wait` before `app.rerun`: a rerun of a run that has not ended gives `NOT_RERUN` with `RERUN_REFUSED_SOURCE_NOT_ENDED`.
- `app.rerun(run, { reason })` makes a new run from a failed, cancelled or deadline-passed run. The new run has the origin `RERUN_OF`.
  `rerunKeyed` takes a `key: Once(...)`. A rerun of a task run has the queue, the priority of that queue, the attempts and the run limit that the task has now. A rerun of a workflow run keeps the version and the run limit of its source.
- A cancel of a run that the database does not have gives `NOT_APPLIED` with the reason of the absence: `RUN_NOT_FOUND_MAY_STILL_COMMIT` (a transaction can still commit the run: cancel it again later), `RUN_NOT_FOUND`, `RUN_DROPPED_BY_RETENTION` or `RUN_DROPPED_OUTSIDE_RETENTION`.
- A cancel of a run of a workflow step is refused (`TASK_RUN_IS_STEP_OF_WORKFLOW_RUN`): cancel the workflow run.

## Caller transactions

`app.inTransaction(connection, body)` runs `body` in a transaction on a driver connection to the Perennial database.
Give one client (`await pool.connect()`), not a `Pool` of `pg`: a pool is a defect. An object of your own with a `query` method must use one connection too: Perennial cannot see a pool behind it, and statements could commit on their own.
The connection must have no open transaction: do not send `BEGIN` before the call. An open transaction is a defect too.
Perennial sends `BEGIN` and `COMMIT`: send no `COMMIT` and no `ROLLBACK` in the body. A new run with no key is written in that transaction; every other call is held. The object of a call says when the call takes effect:

| Are your tables in the Perennial database? | Which call do you make? | Use | What it guarantees |
|------|------|------|------|
| Yes | `send`, `start`, `sendBatch`, `startBatch` or `rerun`, with no key | `tx.now` | The run exists if and only if your transaction commits. |
| Yes | A call with a key, or a signal | `tx.afterCommit` | Perennial applies the call after your commit. The apply can refuse it: read its answer. |
| No, in a separate app database | Any call | `tx.afterCommit`, through the outbox table of that database | The same as in the row above, while the app database keeps each commit that a worker has read: use synchronous replication on it, and promote its synchronous standby. `check --live` does not read its replication settings. |

- `tx.now` writes the call in that transaction: `send`, `start`, `sendBatch`, `startBatch`, `rerun`. The run exists if and only if the transaction commits.
- `tx.afterCommit` holds the call: `sendKeyed`, `sendBatchKeyed`, `startKeyed`, `startBatchKeyed`, `signal`, `signalOrStart`, `rerunKeyed`. Perennial applies it after the commit, and the apply can refuse it.

`tx` has no call of its own.
`tx.connection` runs your own SQL in the same transaction.

<!-- check: run runCallerTransactionExample -->
```ts
import assert from "node:assert/strict";

import { Client } from "pg";
import { Definitions, TestRuntime } from "perennial-engine";

async function sendWithTheOrder(app: Perennial, connection: Client, orderId: string): Promise<string> {
  const done = await app.inTransaction(connection, async (tx) => {
    await tx.connection.query("INSERT INTO orders (id) VALUES ($1)", [orderId]);

    return await tx.now.send(chargeCard, { account: orderId, cents: 500 });
  });

  switch (done.kind) {
    case "COMMITTED":
      return done.value.kind === "SENT_ON_COMMIT" ? `exists: ${done.value.run.id.toText()}` : "the send was refused";
    case "ROLLED_BACK":
      return "a failed call turned the commit into a rollback";
    case "NOT_COMMITTED":
      return `not committed: ${done.reason.code}`;
    case "MAYBE_COMMITTED":
      return `reconcile by ids: ${done.reason.runIds.length}`;
    default:
      return done satisfies never;
  }
}

export async function runCallerTransactionExample(url: string): Promise<void> {
  const created = await TestRuntime.create(Definitions({ tasks: [chargeCardBody] }), { url });

  assert.ok(created.kind === "OK", "test runtime refused");

  const runtime = created.value;
  const connection = new Client({ connectionString: url });

  try {
    await connection.connect();
    await connection.query("CREATE TABLE orders (id text PRIMARY KEY)");

    const text = await sendWithTheOrder(runtime.app, connection, "order-1");

    assert.match(text, /^exists: /);
    assert.equal((await connection.query("SELECT count(*)::int AS n FROM orders")).rows[0]?.n, 1);
  } finally {
    await connection.end();
    await runtime.close();
  }
}
```

- A call in a caller transaction has no `MAYBE_...`: a failed call leaves the transaction able only to roll back, and the commit decides.
  A statement that fails in a call gives `CALLER_TRANSACTION_FAILED` with its `cause`: a database code, `TRANSACTION_ALREADY_ABORTED`, `SQLSTATE_NOT_CLASSIFIED` or `CALLER_DRIVER_FAILED` (`detail` has the text of the server or the driver). The transaction can only roll back. Run the whole transaction again.
  The outcome of the whole block is `COMMITTED`, `ROLLED_BACK`, `NOT_COMMITTED` or `MAYBE_COMMITTED` (reconcile by `reason.runIds`).
- A call of `tx.now` gives `SENT_ON_COMMIT`, `STARTED_ON_COMMIT`, `BATCH_SENT_ON_COMMIT`, `BATCH_STARTED_ON_COMMIT` or `RERUN_ON_COMMIT`.
  Nothing of a workflow runs at the start: a worker builds the graph, or runs the function for the first time, after the commit. A start in the transaction does not read a run limit: at a full limit that refuses, its run ends `REFUSED_BY_RUN_LIMIT` after the commit.
  A call of `tx.afterCommit` gives a held outcome (`SEND_HELD`, `START_HELD`, `SIGNAL_HELD`, ...). Read its answer with `app.heldAnswer(held.call)`. Import a type name of these calls from `perennial-engine/sets` (`TxKeyedSendOutcome`, `HeldKeyedSendAnswer`), not from `perennial-engine`. A refusal at the apply also writes a `HELD_CALL_REFUSED_EVENT` to the feed and to `app.ops.onNotice`. Its `callId` equals `held.call.id`. The answer comes after your commit, so a request that has answered its user does not see it. `ALREADY_SENT` and `ALREADY_STARTED` are no refusals: they write no event, also when the run of the key has failed. Only `app.heldAnswer` gives them, for `repeatRecords` after the apply (1 day by default). For a call that must start again after a failed run, choose the key as "Keyed send" says.
- `app.inTransaction(connection, { database: "name" }, body)` wraps a connection to a separate app database declared in `appDatabases`.
  Install the outbox once with `app.ops.installOutbox("billing")` (idempotent). It has only `tx.afterCommit`, with every call. Each call writes one outbox row, and a worker relays it. See `configs.md`.
- An exception that the body throws rolls the transaction back and is thrown again. It is not a Perennial failure. A `BEGIN` or a `COMMIT` that fails for a cause that does not pass, for example a deferred constraint, throws the error of the driver too, and nothing is stored.

## The client has one app type

`Perennial` is the app. Every call is `async`. There is no blocking twin. A body gets its own caller (`attempt.app`, the workflow context): a call of the app inside a worker child process is a defect.

## Test a task

`TestRuntime` runs the tasks in the process, on a real PostgreSQL test database, with a clock that the test moves.
`runUntilIdle` runs every due item. `clock.advance` makes retries and delays due.
The full surface is in `configs.md`, `Test runtime`.

<!-- check: run runRetryExample -->
```ts
const flakyTotal = defineTask({
  name: "flaky_total",
  input: ChargeInput,
  output: h.int(),
  errors: [CardDeclined],
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(30),
  retry: Retry.fixed({ maxAttempts: 3, delay: Duration.seconds(5), on: [CardDeclined] }),
});

const flakyTotalBody = implement(flakyTotal, async (attempt, input): Promise<TaskResult<number, CardDeclined>> => {
  if (attempt.number < 3) {
    return err(CardDeclined({ declineCode: `ATTEMPT_${attempt.number}` }));
  }

  return ok(input.cents);
});

const TEST_DEFINITIONS = Definitions({ tasks: [flakyTotalBody] });
const READ_ONCE = Duration.seconds(0);

export async function runRetryExample(url: string): Promise<void> {
  const created = await TestRuntime.create(TEST_DEFINITIONS, { url });

  assert.ok(created.kind === "OK", "test runtime refused");

  const runtime = created.value;

  try {
    const sent = await runtime.app.send(flakyTotal, { account: "a-1", cents: 700 });

    assert.ok(sent.kind === "SENT");
    ignore(await runtime.runUntilIdle({ maxItems: 100 }));
    assert.equal((await runtime.app.wait(sent.run, { maxWait: READ_ONCE })).kind, "STILL_OPEN");

    // Attempts 2 and 3 wait for their retry delay.
    for (let retry = 0; retry < 2; retry += 1) {
      ignore(await runtime.clock.advance(Duration.seconds(5)));
      ignore(await runtime.runUntilIdle({ maxItems: 100 }));
    }

    const ended = await runtime.app.wait(sent.run, { maxWait: READ_ONCE });

    assert.ok(ended.kind === "COMPLETED");
    assert.equal(ended.value, 700);
  } finally {
    await runtime.close();
  }
}
```

A keyed send, a delay, a cancel and a rerun on the test runtime:

<!-- check: run runKeyCancelRerunExample -->
```ts
export async function runKeyCancelRerunExample(url: string): Promise<void> {
  const created = await TestRuntime.create(Definitions({ tasks: [chargeCardBody] }), { url });

  assert.ok(created.kind === "OK", "test runtime refused");

  const runtime = created.value;

  try {
    const app = runtime.app;
    const key = Once("charge-order-1", { keep: Duration.days(1) });
    const first = await app.sendKeyed(chargeCard, { account: "o-1", cents: 500 }, { key });
    const again = await app.sendKeyed(chargeCard, { account: "o-1", cents: 500 }, { key });
    const other = await app.sendKeyed(chargeCard, { account: "o-1", cents: 900 }, { key });

    assert.ok(first.kind === "SENT");
    assert.ok(again.kind === "ALREADY_SENT" && again.run.id.toText() === first.run.id.toText());
    assert.ok(other.kind === "KEY_CONFLICT" && other.run.id.toText() === first.run.id.toText());

    const delayed = await app.send(chargeCard, { account: "o-2", cents: 500 }, { delay: Duration.hours(1) });

    assert.ok(delayed.kind === "SENT");
    ignore(await runtime.runUntilIdle({ maxItems: 100 }));

    const cancelled = await app.cancel(delayed.run, { scope: "ONLY_IF_NOT_RUNNING", reason: "not needed" });

    assert.equal(cancelled.kind, "APPLIED");

    const ended = await app.wait(delayed.run, { maxWait: READ_ONCE });

    assert.ok(ended.kind === "NOT_COMPLETED" && ended.reason.kind === "CANCELLED");

    const rerun = await app.rerun(delayed.run, { reason: "needed after all" });

    assert.ok(rerun.kind === "RERUN" && rerun.run.id.toText() !== delayed.run.id.toText());
  } finally {
    await runtime.close();
  }
}
```
