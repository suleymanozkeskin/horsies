---
title: Serialization
section: shared
summary: The stored form of every user value, the codec header and the value codec, the strict JSON rules of the core, and where task results and errors are stored.
related: [database-schema, ../questions-and-answers]
tags: [internals, serialization, codec, strict JSON, stored values]
---

## Model

The database stores values. It does not store class identity. The reader declares the type, and the declared type drives each decode.

- A definition declares the type of its input and of its result. `AsyncPerennial.create` (TypeScript `Perennial.create`, Rust `Client::create`) returns `Err(InvalidConfig)` for a type that cannot cross the wire.

## Stored Value Form

Every user value column is `bytea`. The bytes are:

| Part | Size | Content |
|------|------|---------|
| Header | 1 byte | `0x00`: canonical bytes, no custom codec. `0x01`: bytes that a custom value codec produced |
| Payload | The rest | The canonical form of the value: UTF-8 JSON text, or the bytes that the codec made from it |

The engine never decodes or compares stored value bytes in SQL. An equality check compares digests. The digest is computed over the canonical plain bytes, before the codec runs. A digest is the first 16 bytes of a SHA-256 over this input: the length of the domain name as an 8-byte big-endian integer, the domain name, the part count as an 8-byte big-endian integer, then for each part its length as an 8-byte big-endian integer and its bytes. The domain name differs for each kind of digest.

A header `0x00` value is readable when a custom codec is configured. This allows a rolling change from plain to custom encoding. A header `0x01` value is refused when no custom codec is configured.

## Stored Form of Non-JSON Types

The Python client writes these JSON forms:

| Python type | JSON form |
|-------------|-----------|
| `bytes` | Padded base64 text |
| `uuid.UUID` | Text of the UUID |
| `datetime` (with a time zone) | ISO 8601 text in UTC. A `datetime` with no time zone is refused |
| `date`, `time` | ISO 8601 text |
| `Decimal` | Text. A value that is not finite is refused |
| `timedelta` | An integer count of microseconds |
| `Enum` | The form of its value |
| `list`, `tuple` | A JSON array |
| `set`, `frozenset` | A JSON array. The items are in the order of their JSON texts, so equal sets have one text in every process |
| A dataclass, a `TypedDict`, a pydantic model | A JSON object of its fields. Each field has the form of its declared type in this table |
| `TaskRunRef` | `{"id": "tr_...", "task_name": "charge_card"}` |
| `DurableRunRef`, `GraphRunRef` | `{"id": "wr_...", "form": "DURABLE_FUNCTION", "workflow_name": "order", "workflow_version": 1}`. The `form` of a graph run is `"GRAPH"` |

A run ref that was made from an id alone (`of_id`) has `null` for the name and the version. The three refs have three JSON forms, so an input can have a field of the type `AnyWorkflowRunRef` or `AnyRunRef`, which takes a ref of any run.

TypeScript writes an `Instant` as `YYYY-MM-DDTHH:MM:SS[.ffffff]Z` text and `bytes` as padded base64 text. See [Wire Types](/perennial/typescript/tasks/wire-types/) for each TypeScript type.

### Memory of Python Records

Declare a dataclass that passes through tasks with `@dataclass(frozen=True, slots=True)`. The stored form is the same with and without slots. A record without slots keeps its fields in a `__dict__`, and Perennial reads that `__dict__` when it writes the record. On CPython 3.13, a record of five fields takes 72 bytes with slots. Without slots it takes 112 bytes, and 176 bytes after Perennial has written it. These numbers do not include the values of the fields. A record with slots has no weak reference and no `functools.cached_property`; use `weakref_slot=True` for weak references.

### Unions

A stored value holds the JSON form and not the type that wrote it. The Python client gives the JSON value to the first type of the union that writes this value: `int | str`, `float | int` and a union of dataclasses with a required `Literal` field of their own read back as they were written.

Two types that share one JSON form cannot stand in one union, because a value of one type would read back as a value of the other. `perennial check` and the start of an app refuse such a union with `UNION_MEMBERS_SHARE_JSON_FORM`:

| Union | Shared form |
|-------|-------------|
| `bytes \| str`, `datetime \| str`, `uuid.UUID \| str` | Text |
| `timedelta \| int` | An integer |
| `set[int] \| list[int]` | A JSON array |
| `dict[str, int] \| Point`, where `Point` is a dataclass with `int` fields | A JSON object |

Keep one of the two types, or put each type into a dataclass of its own with a required `Literal` field.

## Where Results and Errors Are Stored

These three files define the tasks, the app of the worker and a producer. The tasks return a value, return a declared error with data, and raise an exception.

`tasks.py`:

```python title="tasks.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Err, Execution, Ok, TaskResult


@dataclass(frozen=True)
class OrderInput:
    order_id: str
    quantity: int
    price: float


@dataclass(frozen=True)
class OrderSummary:
    order_id: str
    total: float


class CardDeclined(perennial.Error, code="CARD_DECLINED"):
    decline_code: str


@perennial.task("summarize_order", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def summarize_order(attempt: AsyncAttempt, input: OrderInput) -> TaskResult[OrderSummary]:
    return Ok(OrderSummary(order_id=input.order_id, total=input.quantity * input.price))


@perennial.task("charge_card", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def charge_card(attempt: AsyncAttempt, input: str) -> TaskResult[str, CardDeclined]:
    return Err(CardDeclined(decline_code="05"))


@perennial.task("explode", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def explode(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    raise ValueError("bad input: " + input)


DEFINITIONS = Definitions(tasks=(summarize_order, charge_card, explode))
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "serialization-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=10)),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]), worker=WORKER):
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

from perennial import AsyncPerennial, Database, Err, Ok, Sent

from tasks import DEFINITIONS, OrderInput, charge_card, explode, summarize_order


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.send(summarize_order, OrderInput(order_id="o-1", quantity=3, price=2.5)):
            case Sent(run):
                print("summarize_order:", type(await app.wait(run, max_wait=timedelta(seconds=30))).__name__)
            case other:
                raise SystemExit(f"not sent: {other}")
        match await app.send(charge_card, "card-1"):
            case Sent(run):
                print("charge_card:", type(await app.wait(run, max_wait=timedelta(seconds=30))).__name__)
            case other:
                raise SystemExit(f"not sent: {other}")
        match await app.send(explode, "x"):
            case Sent(run):
                print("explode:", type(await app.wait(run, max_wait=timedelta(seconds=30))).__name__)
            case other:
                raise SystemExit(f"not sent: {other}")


asyncio.run(main())
```

Run `perennial worker app:app`, then `python producer.py`. The producer prints:

```text
summarize_order: Completed
charge_card: CardDeclined
explode: NotCompleted
```

These queries read the stored forms of the three task runs.

```sql
SELECT n.name, encode(r.input, 'escape') AS input
FROM perennial.perennial_task_runs r
JOIN perennial.perennial_task_names n ON n.task_name_id = r.task_name_id
ORDER BY n.name;
```

```text
      name       |                      input                      
-----------------+-------------------------------------------------
 charge_card     | \000"card-1"
 explode         | \000"x"
 summarize_order | \000{"order_id":"o-1","quantity":3,"price":2.5}
(3 rows)
```

```sql
SELECT n.name, e.outcome,
       encode(e.result, 'escape') AS result,
       e.error_message,
       encode(e.error_data, 'escape') AS error_data,
       c.code
FROM perennial.perennial_task_run_ends e
JOIN perennial.perennial_task_names n ON n.task_name_id = e.task_name_id
LEFT JOIN perennial.perennial_error_codes c ON c.error_code_id = e.error_code_id
ORDER BY n.name;
```

```text
      name       | outcome |               result               |      error_message       |        error_data         |        code         
-----------------+---------+------------------------------------+--------------------------+---------------------------+---------------------
 charge_card     |       2 |                                    |                          | \000{"decline_code":"05"} | CARD_DECLINED
 explode         |       2 |                                    | ValueError: bad input: x |                           | UNHANDLED_EXCEPTION
 summarize_order |       1 | \000{"order_id":"o-1","total":7.5} |                          |                           | 
(3 rows)
```

`encode(..., 'escape')` shows the header byte `0x00` as `\000`.

| Fact | Column | Form |
|------|--------|------|
| Input of a task run | `perennial_task_runs.input` | Header, then the JSON of the input. A dataclass is a JSON object of its fields |
| Value of a completed task run | `perennial_task_run_ends.result` | Header, then the JSON of the value |
| Outcome of a task run | `perennial_task_run_ends.outcome` | `1` completed, `2` failed, `3` cancelled, `4` expired |
| Error code | `perennial_task_run_ends.error_code_id` | A row of `perennial_error_codes`. The code starts with `A-Z`, then uses 0 to 63 bytes of `A-Z`, `0-9` and `_` |
| Error message | `perennial_task_run_ends.error_message` | Text. It is NULL for a declared error |
| Data of a declared error | `perennial_task_run_ends.error_data` | Header, then the JSON of the data of the error |
| Value of a succeeded workflow step | `perennial_task_run_ends.result` for a step with a task run of its own (a task, an inline step, a database step). `perennial_workflow_run_steps.envelope` for every other step | Header, then the JSON of the value |
| Input and result of a workflow run | `perennial_workflow_runs.input`, `result_or_error` | Header, then JSON |
| Signal payload | `perennial_workflow_run_signals.payload` | The value codec output of the canonical encoding of the signal value |
| Published value | `perennial_task_run_published_values.value`, `perennial_workflow_run_published_values` | A task run: one stored value for each run and name. A workflow run: the table has no value column. The value is the `envelope` of the durable step that published it, or the value of the graph node that published it |

A workflow run reads the same forms. For the graph example of [First Graph](/perennial/quick-start/first-graph/), the input and the result of the run (`state` 7 is completed) read:

```sql
SELECT state, encode(input, 'escape') AS input, encode(result_or_error, 'escape') AS result_or_error
FROM perennial.perennial_workflow_runs;
```

```text
 state |           input            | result_or_error 
-------+----------------------------+-----------------
     7 | \000{"first":3,"second":4} | \00014
(1 row)
```

## Value Roles

The codec gets the role of each value. A role fixes the stored bound.

| Role | Stored bound |
|------|--------------|
| `INPUT`, `OUTPUT`, `SIGNAL_PAYLOAD`, `PUBLISHED_VALUE`, `STORED_SCHEDULE_INPUT` | 267,386,880 bytes |
| `ERROR_DATA`, `REPLY` | 268,435,456 bytes (the value bound plus 1,048,576) |
| `RECORDED_VALUE` | 1,048,576 bytes, and 1,048,575 plain bytes |
| `OUTPUT_CHUNK` | 65,537 bytes (65,536 and the header) |
| `KEY_TEXT`, `MATCH_KEY_TEXT` | 1,024 bytes stored, 255 bytes plain |

### The Size Limit of a Stored Value

The cluster setting `stored_value_limit` (TypeScript: `storedValueLimit`) can lower these bounds. It is one of two choices:

| Choice | Meaning |
|--------|---------|
| `StoredValueLimit.at_most_bytes(n)` | At most `n` bytes, 1,024 to 267,386,880. The default is 8,388,608 bytes (8 MiB). |
| `StoredValueLimit.LARGEST_STORABLE` | The largest value that Perennial can store: 255 MiB in this release. The app sets no limit of its own, and the limit follows the release when a later one can store more. |

- **Why 255 MiB:** `pg_dump` writes a row as one line of at most 1 GiB, with each `bytea` as hex, so two characters for each byte. The row of a workflow run holds two values, its input and its result.
- **Why 8 MiB by default:** a connection that carried more than 8 MiB in one statement or one row is closed when it goes back to its pool, so that it does not keep that memory. A larger limit is correct. Each larger value then costs a new connection.
- **What a large value costs:** several copies of it exist at once. A task of the Python client that returns 255 MiB takes about 3 times that size in the worker, 2 times in the child process and 4 times in the PostgreSQL process.
- **Two values in one held call:** a `signal_or_start` that waits for a commit (`tx.after_commit`) or in an outbox keeps the input and the signal payload in one stored payload of at most 268,435,456 bytes (256 MiB). A call above that is refused with `VALUE_TOO_LARGE`, also when each of the two values is inside the limit.
- The database holds the choice and not the number of `LARGEST_STORABLE`. `perennial check --live` reports `WORKERS_DISAGREE_ON_CLUSTER_SETTINGS` when a live worker registered the other choice, also when both give the same number.

For larger data, store the data in a file store and send its address.

### Results above the Limit

A task that returns a value above the limit ends with `RESULT_TOO_LARGE`:

- The limit is the one that the last worker start registered in the database. A worker that still runs with a lower limit in its definitions does not refuse a value that the registered limit takes.
- A worker that still runs with a higher limit in its definitions takes a task result up to that limit until it stops.
- With a value codec, the limit applies to the bytes that the codec gives.
- The encode itself stops when the JSON text is above 267,386,880 bytes, and the rest of the value is not read. This holds with a value codec too, also when the codec would make the text shorter.
- The Python and TypeScript clients encode a large value in pieces, and they decode a large input before the body in pieces too. The event loop turns between two pieces, so the other runs of the process go on. In Python the write and the parse of the JSON text are one piece each.

An encode above the bound is refused before the write. See [Database Schema](/perennial/internals/database-schema/#stored-values).

## Value Codec

A value codec transforms stored values, for example to encrypt or to compress them. The Python client takes it in `AsyncPerennial.create(..., value_codec=)`, TypeScript in `Perennial.create(definitions, { valueCodec })`, and Rust in `Config::value_codec`. A codec has two methods:

| Method | Arguments | Returns |
|--------|-----------|---------|
| `encode` | `data: bytes`, `context: CodecContext` | The encoded bytes |
| `decode` | `data: bytes`, `context: CodecContext` | The canonical bytes, or `None` when the key of the run tree was destroyed |

- `data` is the canonical bytes without the header.
- `context.role` is the role of the value. `context.root` is the root of its run tree. Every reader gives the codec the role and the root that the writer gave: also a durable body that reads or awaits a value of another run.
- A `decode` that returns `None` makes the value read as erased.
- A codec that raises is reported as the refusal `VALUE_CODEC_REFUSED`. It does not crash the process.
- A codec that raises while a worker applies a [held call](/perennial/operations/send-in-your-transaction/) does not end the call. The call stays queued, the worker applies the calls after it, and it tries the call again until the codec reads the value.
- When the codec raises on the value of a `ctx` call of a durable body, or on a stored outcome, signal or answer that the call reads, the call records nothing and the wake-up ends. The worker releases the run, and the run is due again after 5 seconds. The next wake-up makes the call again. The run is not quarantined, and no crash is counted.
- The same applies when the codec raises on the input of a durable run, or when the worker has no `value_codec` and a stored value needs one. The next wake-up replays the body to its end.
- When the codec raises on the value that the body returned, or on the data of its error, the wake-up ends with `RESULT_REFUSED_BY_VALUE_CODEC`. The run is due again after 30 seconds, and the end counts toward `wake_up_crash_limit`: at that limit the run is quarantined. See [Worker Architecture](/perennial/workers/worker-architecture/).
- A graph follows the same rule: when the codec raises on the input of the run, on the input of a node, or on a value that a node or the output of the run needs, the run is due again after 5 seconds. The nodes that started go on.
- The worker writes a warning that names the `value_codec` setting.
- A codec that raises for the result of a task run does not lose the end of the run. The worker encodes the result again for half of `self_stop_after`. If the codec still raises, the attempt fails with the code `RESULT_REFUSED_BY_VALUE_CODEC`, and the result is not stored. Another attempt follows when the retry policy names this code. Error data that the codec refuses is left out, and the failure keeps its code and its message.
- A codec that raises for the output of an inline step ends the step failed with the code `RESULT_REFUSED_BY_VALUE_CODEC`. Another attempt starts only when the retry policy names this code. Without one, the function gets the failure and decides what follows.
- The codec does not see the text of an error. So the text about a refused value holds no part of the value: it names the place by declared names and by positions, as `prices[entry 2]`, what the type wants, and the kind that was found. The words of your own validator, reader or exception are stored as you write them.
- Every process of a deployment must configure the same codec.

The root of a value is the first of these that exists: the root workflow run of its tree, the first task run of its rerun chain, the run itself. All values of one tree have one root. When the key of a root is destroyed, all values of the tree are erased together. A schedule input has the schedule as its root. A signal that a caller transaction holds has its call as its root.

## Strict JSON

The core reads and writes JSON text with these rules:

- `NaN`, `Infinity` and `-Infinity` are refused.
- An integer has at most 4,300 digits.
- A number with a fraction or an exponent is a finite binary64 float. `1e400` is refused.
- A string with a lone UTF-16 surrogate, such as `\ud800`, is refused. A surrogate pair is one valid character.
- An object repeats no key. Keys compare after unescaping.
- A stored text is UTF-8 and not empty. A byte order mark is refused.
- A stored text has at most 300 levels of arrays and objects.

A value that user code builds has two more rules:

- At most 200 levels of arrays and objects, so the engine has room for the levels that it puts around a value. The data of a declared error has at most 199 levels, because the error object around it is one level.
- No key that only the engine writes: a key that starts with `__h_` or `__perennial_`, and the key `__builtin_task_code__`.

The value that a body returns has these rules in every client. A task run or a step that returns another value fails with `RETURN_VALUE_NOT_STORABLE`. A workflow run is quarantined with that reason and keeps its recorded steps, so a corrected build and an unblock complete it.

A text that is not UTF-8 is refused for that fault first. A value or a text with several other faults is refused for the first one in the order of its text. For example, `{"a": {"k": 1, "k": 2}, "b": NaN}` is refused for the repeated key. A text that is read as a declared type is checked in this order: not UTF-8, then the first fault of the text in its order, then the first fault against the type. The data of an error whose definition declares no data schema gets the text checks only.

An error text never names a value of the text, because the text can be task input.

A send whose input breaks a rule of a user value returns `NotSent` with the code `INPUT_REFUSED`:

| Input of `app.send` | Result |
|---------------------|--------|
| A dataclass with `price=float("nan")` | `NotSent`, `INPUT_REFUSED` |
| A `dict` with the key `__h_marker` | `NotSent`, `INPUT_REFUSED` |
