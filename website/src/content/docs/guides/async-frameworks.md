---
title: Async Frameworks
section: python
summary: Own the app in the lifespan of an ASGI framework, call the async forms from coroutines, and use the blocking Perennial app only in plain def routes.
related: [send-from-http-route, ../configuration/broker-config, ../quick-start/getting-started]
tags: [guides, async, fastapi, asgi, event loop, lifespan]
---

# Async Frameworks

An ASGI application runs route code on an event loop. Perennial has an async app, `AsyncPerennial`, and a blocking app, `Perennial`. Both take the same arguments and have the same calls. On an event loop, use the async app.

## Own the App in the Lifespan

Build the app in the lifespan and close it at the end. `AsyncPerennial.create` opens no connection, so a configuration error stops the start of the server. `async with app:` closes the connections at shutdown.

The close waits up to 5 seconds for the calls in flight that write, so each of them ends with its answer. A write that takes longer can end with a defect, and what it wrote may be stored. The app then logs a warning with the count of these writes, and `await app.close()` returns it as `ClosedWithWritesUnfinished(unfinished)`. A read or a wait in flight can end with a defect. A call after the close is a defect.

<!-- check: skip partial -- imports and DEFINITIONS are in the service of Send from an HTTP Route -->
```python
@asynccontextmanager
async def lifespan(api: FastAPI) -> AsyncGenerator[None]:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")
    async with app:
        api.state.perennial = app
        yield
```

The complete service is on [Send from an HTTP Route](/perennial/guides/send-from-http-route/). One app serves every request of the process. Do not create an app per request.

## Call the Async Forms in Coroutines

In an `async def` route, `await app.send(...)`, `await app.start(...)` and `await app.wait(...)` run on the loop of the server. Each returns its outcome as a value.

## The Blocking App in a Plain `def` Route

FastAPI runs a plain `def` route in a thread pool. A thread of the pool has no event loop, so the blocking `Perennial` app works there. A blocking call on a thread that runs an event loop is a defect. It raises `PerennialDefect` with the text `a blocking client call was made on a thread that runs an event loop`. The program below uses the `tasks.py` of [Send from an HTTP Route](/perennial/guides/send-from-http-route/).

<!-- check: skip partial -- uses tasks.py of Send from an HTTP Route -->
```python title="blocking_probe.py"
import asyncio
import os

from perennial import Database, Err, Perennial, PerennialDefect, Ok

from tasks import DEFINITIONS, WelcomeInput, send_welcome

match Perennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
    case Ok(app):
        pass
    case Err(error):
        raise SystemExit(f"invalid Perennial config: {error.problems}")

with app:
    outcome = app.send(send_welcome, WelcomeInput("a@example.com"))
    print("outside a loop:", type(outcome).__name__)

    async def inside_a_loop() -> None:
        try:
            app.send(send_welcome, WelcomeInput("b@example.com"))
        except PerennialDefect as defect:
            print("inside a loop: PerennialDefect", defect)

    asyncio.run(inside_a_loop())
```

Output:

```text
outside a loop: Sent
inside a loop: PerennialDefect client handle: a blocking client call was made on a thread that runs an event loop
```

## Things to Avoid

- Do not call the blocking app from a coroutine. Use `AsyncPerennial`.
- Do not create an app per request. Each app opens its own connection pool.
