---
title: Fencing Token
section: shared
summary: The fencing token and the operation key of an attempt, how a store refuses the late writes of a stale attempt with the token, how a store drops a repeated write with the key, and the limits of both.
related: [task-lifecycle, ../workers/heartbeats-recovery, ../tasks/retry-policy, ../tasks/defining-tasks, guarantees, ../operations/send-in-your-transaction]
tags: [fencing token, operation key, attempt, stale attempt, retry, rerun, conditional write, idempotency]
---

# Fencing Token

Each attempt of a task run has two facts that task code passes to other systems:

- `attempt.fencing_token` is an integer that grows with each attempt. A store refuses a write whose token is lower than the token that it holds.
- `attempt.operation_key` is a string that is the same in every attempt of the run and in every rerun of it. A store that sees the same key again drops the repeated write.

## Why and When

An attempt can still write after Perennial started a later attempt of its task run:

- The reaper ends a running attempt of a dead worker with `ATTEMPT_LOST_WITH_WORKER`. The retry policy can then start a later attempt. A machine that stood still longer than the [settle span](/perennial/workers/heartbeats-recovery/) after that can still run the earlier attempt.
- A child process of a frozen worker ends itself when its lease passes, with exit code 83. Until then it can run code.
- A request that the first attempt sent to another system can arrive after the later attempt started.

See [Heartbeats and Recovery](/perennial/workers/heartbeats-recovery/).

Perennial refuses each late write of the first attempt to its own tables. That holds for the output, the published values and the end of the attempt, and for each call through `attempt.app` that writes: a send, a start, a signal, a command. Such a call commits only while the attempt holds its claim. A later call writes nothing and gives the reason `AttemptLostClaim` (`ATTEMPT_LOST_CLAIM`). A stop request alone does not end the claim: a body that a cancel asked to stop can make its calls until its attempt ends.

Perennial cannot refuse the writes of that attempt to your database, your payment provider or your cache. Use the fencing token for the stale write. Use the operation key for the repeated write.

## The Contract

### The Fencing Token

- Two reads in one attempt give the same token.
- An attempt that runs after another attempt of the same operation chain has a strictly greater token. This holds across retries and across reruns, while no failover loses the begin of an attempt.
- **After a failover that lost the begin of an attempt, two runs of the body can have the same token.** The new primary gives the attempt number again, and the first body can still run. Both pass a fence that takes a lower or equal token. An asynchronous standby can lose a begin. To exclude it, let each commit wait for a synchronous standby and promote that standby: see [Replication and Failover](/perennial/concepts/guarantees/#replication-and-failover). The operation key is the same in both runs, so a store that drops a repeated key still accepts one effect.
- The token depends on no clock.
- A claim that never started runs no task code, so its token is never seen.
- The token is an integer that fits a PostgreSQL `bigint` and a JSON number.

The token is `(rerun_epoch << 16) | attempt`. The attempt number of a task row is from 1 to 32,767. A run that is not a rerun has `rerun_epoch` 0. A rerun takes its epoch from a sequence in its own insert, so every rerun of a chain has a greater epoch than every run that was inserted before it. Compare the tokens of one operation chain. Do not write code that depends on the number itself.

The tokens of two operation chains have no order. Compare a token only with a token of the same operation key.

### The Operation Key

- The key is the id of the first task run of the operation chain, as text.
- A task run that is not a rerun is its own chain. Every retry of it has the same key.
- A rerun (`app.rerun`) joins the chain of its source. It has the key of the source, and a greater token than every attempt before it.
- Every other new task run has its own key: a send, a graph node and a durable step that is not a rerun.
- A read of a run gives the same key as `operation_key` of the run record.

The key is an equality key. The key says that two attempts belong to one operation. It does not say which attempt is the later one: use the token for that.

## How To

### Read the Token and the Key

| Client | Read |
|--------|------|
| Python | The first parameter of a task body is the attempt: `Attempt` for a `def` body, `AsyncAttempt` for an `async def` body. `attempt.fencing_token` is an `int` and `attempt.operation_key` is a `str` |
| Rust | `attempt.fencing_token()` is a `u64` and `attempt.operation_key()` is a `&str` |
| TypeScript | `attempt.fencingToken` is a `number` and `attempt.operationKey` is a `string` |

The core refuses a read outside a run. The Python test runtime gives an attempt to a body that a test runs.

### Fence the Writes

1. Use the operation key as the key of the fence. Each operation has its own fence.
2. At the start of the body, take the fence: write the token when the stored value for the key is lower or equal. When the write changes no row, a later attempt holds the fence. Stop the body.
3. Make each later write conditional on the stored value, in one of two forms:
   - One conditional statement on the row that the write changes, with the value in that row.
   - One transaction that locks the fence row (`FOR SHARE`), checks the value, and then writes.

A read of the fence with no lock, followed by a write, is not enough. A later attempt can take the fence between the read and the write.

The statements use PostgreSQL. `$1` is the operation key and `$2` is the token.

```sql
CREATE TABLE payment_fences (
    operation_key text   PRIMARY KEY,
    fence         bigint NOT NULL
);

-- Step 2: take the fence. No row back: a later attempt holds the fence.
INSERT INTO payment_fences (operation_key, fence)
VALUES ($1, $2)
ON CONFLICT (operation_key) DO UPDATE SET fence = EXCLUDED.fence
WHERE payment_fences.fence <= EXCLUDED.fence
RETURNING fence;

-- Step 3, second form: lock the fence row, check it, then write.
BEGIN;
SELECT fence FROM payment_fences WHERE operation_key = $1 FOR SHARE;
-- Roll back when the fence is greater than $2.
UPDATE payments SET state = 'charged' WHERE order_id = $3;
COMMIT;
```

The `FOR SHARE` lock holds the fence row until the commit. The `ON CONFLICT DO UPDATE` of a later attempt waits for that lock, so the later attempt takes the fence only after the write committed.

### A Runnable Example

The task `charge` takes the fence in `payment_fences`, then returns a declared error on its first attempt. The retry policy runs a second attempt. The producer then tries to take the fence with the token of the first attempt, and the store refuses it.

`fence.py`:

```python title="fence.py"
import psycopg

CREATE_FENCES = "CREATE TABLE IF NOT EXISTS payment_fences (operation_key text PRIMARY KEY, fence bigint NOT NULL)"

TAKE_FENCE = """
INSERT INTO payment_fences (operation_key, fence)
VALUES (%s, %s)
ON CONFLICT (operation_key) DO UPDATE SET fence = EXCLUDED.fence
WHERE payment_fences.fence <= EXCLUDED.fence
RETURNING fence
"""


async def take_fence(database_url: str, operation_key: str, token: int) -> bool:
    """True when the store holds the token afterwards; False when a greater token holds the fence."""
    async with await psycopg.AsyncConnection.connect(database_url, autocommit=True) as connection:
        await connection.execute(CREATE_FENCES)
        cursor = await connection.execute(TAKE_FENCE, (operation_key, token))
        return await cursor.fetchone() is not None
```

`tasks.py`:

```python title="tasks.py"
import os
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Err, Execution, Ok, Retry, TaskResult

from fence import take_fence


class ChargeAgain(perennial.Error, code="CHARGE_AGAIN"):
    attempt_number: int


@perennial.task(
    "charge",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=15),
    retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=(ChargeAgain,)),
)
async def charge(attempt: AsyncAttempt, order: str) -> TaskResult[str, ChargeAgain]:
    holds_fence = await take_fence(os.environ["DATABASE_URL"], attempt.operation_key, attempt.fencing_token)
    if not holds_fence or attempt.number == 1:
        return Err(ChargeAgain(attempt_number=attempt.number))
    return Ok(f"{order}: attempt {attempt.number} charged with token {attempt.fencing_token}")


DEFINITIONS = Definitions(tasks=(charge,))
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "fence-worker",
    shared_async=SharedAsyncProcesses(
        count=1,
        seats_per_process=4,
        max_drain_time=timedelta(seconds=30),
    ),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
    ):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
```

`producer.py`:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

import psycopg
from perennial import (
    AsyncPerennial,
    Completed,
    Database,
    Err,
    MaybeSent,
    NotCompleted,
    NotRead,
    NotSent,
    Ok,
    Sent,
    StillOpen,
)

from fence import take_fence
from tasks import DEFINITIONS, ChargeAgain, charge


async def main() -> None:
    database_url = os.environ["DATABASE_URL"]
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=database_url)):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.send(charge, "order-1"):
            case Sent(run):
                pass
            case NotSent(reason):
                raise SystemExit(f"send refused ({reason.code}): {reason.detail}")
            case MaybeSent() as maybe:
                raise SystemExit(f"send outcome unknown ({maybe.reason.code})")

        match await app.wait(run, max_wait=timedelta(seconds=30)):
            case Completed(receipt):
                print(receipt)
            case ChargeAgain(attempt_number=number):
                raise SystemExit(f"attempt {number} did not hold the fence")
            case NotCompleted(reason):
                raise SystemExit(f"charge did not complete ({reason.code}): {reason.detail}")
            case StillOpen(state):
                raise SystemExit(f"charge is still open: {state}")
            case NotRead(reason):
                raise SystemExit(f"wait refused ({reason.code}): {reason.detail}")

    async with await psycopg.AsyncConnection.connect(database_url) as connection:
        cursor = await connection.execute("SELECT operation_key, fence FROM payment_fences")
        row = await cursor.fetchone()
    if row is None:
        raise SystemExit("no fence row")
    operation_key, fence = row
    print(f"fence held: {fence}")
    stale_token_taken = await take_fence(database_url, operation_key, fence - 1)
    print(f"write with the token of attempt 1 accepted: {stale_token_taken}")


asyncio.run(main())
```

Run `perennial worker app:app`, then `python producer.py`. The output is:

```text
order-1: attempt 2 charged with token 2
fence held: 2
write with the token of attempt 1 accepted: False
```

How the example works:

- The first attempt takes the fence with token 1 and returns `ChargeAgain`. The policy `Retry.fixed(max_attempts=2, ...)` runs a second attempt after 1 second.
- The second attempt has token 2 and the same `operation_key`. Its write to the store changes the row from 1 to 2.
- The producer repeats the write of attempt 1 (token 1). The `WHERE` clause finds the stored value 2 greater, so the statement changes no row and returns none.
- When `holds_fence` is false, a later attempt holds the fence and the body stops without a write. The example returns the retryable error for that case.

## Limits

- **No later attempt.** When the task failed, was cancelled or expired, no later attempt exists. No greater token exists, so the store does not refuse a stale attempt.
- **A write before the fence.** A stale attempt that writes before the later attempt took the fence is not refused. Take the fence at the start of the body.
- **An atomic store.** The store must do the compare and the write in one atomic step: one statement, or one transaction that locks the fence.
- **One attempt, many writes.** Two writes in one attempt have the same token. The token does not make a repeated write of one attempt safe. Use the operation key as the idempotency key of those writes.
- **Not exactly-once.** The token refuses the writes of an earlier attempt after a later attempt took the fence. It does not make a body run once.
- **Not across chains.** A new task run that is not a rerun has its own key and a token that restarts at 1. The token does not order it against another run.
- **Work that the body starts.** A thread or a process that a body starts has no attempt unless the body passes the attempt on. Read the token and the key in the body and pass them on.

## Proof

Python tests that ran for this page (real Postgres; the first two with real worker processes):

- `test_live_worker_fencing_token_monotonic_and_task_timeout` in `clients/python/tests/e2e/test_live_worker_runtime_behaviours.py`: the token of attempt 2 is greater than the token of attempt 1.
- `test_each_execution_seat_gives_the_fencing_token_of_the_first_attempt_of_its_run` in `clients/python/tests/e2e/test_cluster_live.py`: each execution seat gives the token 1 for the first attempt of its run.
- `test_the_fencing_token_of_each_attempt_grows_with_the_attempt_number_and_the_run_id_stays_the_same` in `clients/python/tests/integration/test_ss2_bounds_tokens_and_payloads.py` (test runtime, 3 execution modes): the token of attempt n is n for a run that is not a rerun, and the run id is the same on each attempt.

Core tests of the rule (names in `core/model/src/core/task/fencing.rs`). They exist and did not run for this page:

- `a_later_attempt_of_one_task_has_a_greater_value`
- `a_rerun_of_a_chain_outranks_every_attempt_of_every_earlier_run`
- `the_token_of_the_greatest_epoch_and_attempt_fits_a_u64`
- `the_operation_key_is_the_chain_root_across_retries_and_reruns_and_differs_per_chain`

The Python tests `test_the_fencing_token_of_a_stand_in_grows_across_a_rerun` (in `clients/python/tests/integration/test_inline_step_end_and_stand_in_token.py`) and the two `test_tok_01_...` tests (in `clients/python/tests/e2e/scenarios/test_tok_01_rerun_tokens.py`) cover the token across a rerun. The Python test `test_a_rerun_of_a_rerun_names_the_failed_rerun_as_its_origin_and_as_its_root_origin` (in `clients/python/tests/integration/test_task_rerun_and_blocking_sends.py`) runs a rerun of a rerun. It does not read the token. The rules for reruns, for the key and for the range of the token rest on the core tests above. The statement "two reads in one attempt give the same token" has no test.

See [Guarantees](/perennial/concepts/guarantees/) for the status of each proof.

## Things to Avoid

**Don't compare tokens of two operation keys.** They have no order.

**Don't read the token as the attempt number.** A rerun adds `rerun_epoch << 16`.

**Don't pass the token to a store that cannot refuse a lower token.** Pass the key to such a store, and let it drop the repeat.

**Don't write the stored token before the body knows that it holds the fence.** Take the fence first, and write after.
