---
title: Web UI Mount
section: python
summary: Mount the monitoring web UI as an ASGI app in a FastAPI or Starlette site, name who reaches it, and check the access rule.
related: [web-ui-overview, web-ui-deployment, action-semantics]
tags: [web ui, mount, asgi, fastapi, authentication]
---

# Web UI Mount

`app.ops.web_ui(access=..., allow_commands=...)` returns the monitoring web UI as an ASGI 3.0 app. Mount it under a path of any ASGI framework.

| `allow_commands` | The app serves |
|------------------|----------------|
| `False` | The page and the read routes. A command route answers 403 `NOT_AUTHORIZED`. |
| `True` | The same, and the command routes of [Action Semantics](/perennial/monitoring/action-semantics/). |

A caller that may view can read the facts of every run and worker of the database that the app is connected to: names, keys, times, codes and error messages. The API gives an input, an output, error data and the payload of a signal as their size at most, never the value. It gives two kinds of value, decoded with the value codec of the app: each published value, as its JSON text up to 64 KiB (a larger one shows its size), and the key of a run limit that is keyed by an input field, which is the value of that field in the input of a run. See [A Value on the Page](/perennial/monitoring/web-ui-overview/#a-value-on-the-page).

## Who Reaches the Web UI

The mount needs `access`. It has two forms:

| `access` | Who gets in |
|----------|-------------|
| `WebAccess.checked_by(rule)` | Your async rule answers for each read and each command with `Ok(level)`: `WebAccessLevel.NO_ACCESS` (the answer is 403), `VIEW`, or `VIEW_AND_COMMAND`. It gets the method, the path below the mount, and the headers with lower-case names. When the rule cannot decide, for example because a session store is down, it gives `Err(AccessRuleFailed(cause))`: the answer is 503 `ACCESS_RULE_FAILED`, the log gets the cause once, and the caller does not. An error that the rule raises is a defect of the rule, and the caller gets nothing: the error goes to your ASGI server, which answers 500. |
| `WebAccess.open_to_every_caller(hosts=[...])` | Each caller that reaches the server. Use it for a server that checks its callers before the mount, or that only trusted callers reach. |

- **`hosts` is the list of names under which the page is served**, such as `["ops.example.com"]` or `["localhost"]`, with no port. A request with another `Host`, or with none, gets 421 `HOST_NOT_SERVED`. A browser that opens the page gets a short page with the cause. Without this check, a page of another site in the browser of a person near the server can point its own name at the address of the server and read the web UI (DNS rebinding). A server that listens on `localhost` only needs the check too. Behind a proxy, list the name that the proxy puts in `Host`. `X-Forwarded-Host` is not read.
- **A rule that gives `VIEW` without a credential is an open door.** A credential is something that another site cannot send: a session cookie, a token. A rule that reads none, for example one that gives every caller `VIEW`, must check the host itself: `request.headers.get("host") == "ops.example.com"`. That example compares the whole text, so it also refuses the name with a port. The second form ignores a port, upper case and a final dot.
- **A rule has no time limit of its own.** A rule that never answers keeps its request open. Set a request timeout in your server, because many servers have none by default, or a timeout on the call that the rule makes.
- The page and its files hold no fact of a run, so the rule is not asked for them. A browser sends the cookies of the site with each call of the page, so a rule for people reads the session cookie of your site.
- With `allow_commands=False` no caller gives a command, whatever `access` grants.

## A First Look on Your Machine

This site shows the runs of [Getting Started](/perennial/quick-start/getting-started/) in a browser. It is open to each caller on your machine, and it gives no command. Install Perennial with its extra `web` (FastAPI and uvicorn):

```bash
uv add "perennial-engine[web]~=0.10.0"
```

`local_ops.py`, in the folder of Getting Started:

<!-- check: skip partial -- uses tasks.py of Getting Started -->
```python title="local_ops.py"
import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import cast

from fastapi import FastAPI
from perennial import AsyncPerennial, Database, Err, Ok, WebAccess
from starlette.types import ASGIApp

from tasks import DEFINITIONS


def build_local_app() -> AsyncPerennial:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


local_app = build_local_app()


@asynccontextmanager
async def lifespan(site: FastAPI) -> AsyncGenerator[None]:
    async with local_app:
        yield


site = FastAPI(lifespan=lifespan)
web_ui = local_app.ops.web_ui(
    access=WebAccess.open_to_every_caller(hosts=["localhost", "127.0.0.1"]),
    allow_commands=False,
)
site.mount("/ops", cast(ASGIApp, web_ui))
```

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
uv run uvicorn local_ops:site
```

Open `http://localhost:8000/ops/`. With the worker of Getting Started running, send the task again, and the page shows the run.

- uvicorn listens on `127.0.0.1` by default, so no other machine reaches the site.
- `hosts` lists the names under which the browser opens the page. The check ignores the port. Another name gets 421 `HOST_NOT_SERVED`.
- `open_to_every_caller` gives each caller the level `VIEW_AND_COMMAND`. With `allow_commands=False` no caller gives a command.
- Do not use this form on a server that other people reach. For that, use a rule: see the next section.

## A Site for Scripts: a Bearer Token

A browser sends no `Authorization` header, so the rule of this section serves scripts. A rule for people reads the session cookie of your site.

The ops site below has no worker. It connects to the same database as the workers, and it uses the same `Definitions` as the workers (`tasks.py` of [Health Reads](/perennial/monitoring/health-reads/)).

`ops_site.py`:

<!-- check: skip partial -- uses tasks.py of Health Reads -->
```python title="ops_site.py"
import hmac
import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import cast

from fastapi import FastAPI
from perennial import AsyncPerennial, Database, Err, Ok, WebAccess, WebAccessLevel, WebAccessRequest
from starlette.types import ASGIApp

from tasks import DEFINITIONS

OPS_TOKEN = os.environ["OPS_TOKEN"]
if not OPS_TOKEN:
    raise SystemExit("OPS_TOKEN is empty: the site does not start without it")


def build_ops_app() -> AsyncPerennial:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


ops_app = build_ops_app()


async def level_of(request: WebAccessRequest) -> Ok[WebAccessLevel]:
    """A caller with the token reads and gives commands. Another caller gets nothing."""
    given = request.headers.get("authorization", "").encode()
    if hmac.compare_digest(given, f"Bearer {OPS_TOKEN}".encode()):
        return Ok(WebAccessLevel.VIEW_AND_COMMAND)
    return Ok(WebAccessLevel.NO_ACCESS)


@asynccontextmanager
async def lifespan(site: FastAPI) -> AsyncGenerator[None]:
    async with ops_app:
        yield


site = FastAPI(lifespan=lifespan)
web_ui = ops_app.ops.web_ui(access=WebAccess.checked_by(level_of), allow_commands=True)
site.mount("/ops", cast(ASGIApp, web_ui))
```

- `level_of` is the rule. A caller without the token gets 403 `NOT_AUTHORIZED`, before the request reaches the database. A rule can also ask a session store: it is async, and it gives `Err(AccessRuleFailed(cause))` when the store does not answer.
- The UI has no WebSocket route. It closes each WebSocket request, and the rule is not asked.
- `hmac.compare_digest` compares the token in constant time.
- The `lifespan` opens the app at the start of the site and closes it at the end.
- `web_ui` returns an `AsgiApp`. Its message type differs from the Starlette type `ASGIApp`, so `cast` states that it is an ASGI app for the type checker.

Run the site with an ASGI server, with `DATABASE_URL` and `OPS_TOKEN` set: `uv run uvicorn ops_site:site`.

## Options of the Page

| Argument | Effect |
|----------|--------|
| `trace_link=` | A `TraceLink`: it links the trace id in a task detail. `TraceLink.parse(text)` reads the template, an `http` or `https` URL with one `{trace_id}`, such as `https://traces.example.com/trace/{trace_id}`. It gives `Ok(link)`, or `Err(InvalidCall)` with the code `TEXT_FORM_MALFORMED` and the rule that does not hold. With no link the page shows the trace id as text. |
| `style_sheet_url=` | Adds the style sheet at this URL to the page, after its own. The URL is a path of your site, or an `http` or `https` URL whose host has only letters, digits, `.` and `-` (a name or an IPv4 address), with a port or none and no user name. A text that is empty, has a space at its start or end, a control character or a `\`, and every other URL, is a `PerennialDefect` where the mount is made, because the browser would block it. |

## Check the Rule

`check_site.py` calls the site through an in-process ASGI transport. No server and no port are needed. Run it with the worker of Health Reads running, and with `DATABASE_URL` and `OPS_TOKEN` set: it pauses the queue `reports` of that program.

`check_site.py`:

<!-- check: skip partial -- imports ops_site, the file of the block above that is not checked -->
```python title="check_site.py"
import asyncio

import httpx

from ops_site import OPS_TOKEN, ops_app, site


async def main() -> None:
    async with ops_app:
        transport = httpx.ASGITransport(app=site)
        async with httpx.AsyncClient(transport=transport, base_url="http://ops.example") as client:
            anonymous = await client.get("/ops/api/health")
            print("no token:", anonymous.status_code, anonymous.json()["code"])

            headers = {"Authorization": f"Bearer {OPS_TOKEN}"}
            health = await client.get("/ops/api/health", headers=headers)
            print("token, read:", health.status_code)

            no_intent = await client.post("/ops/api/queues/reports/pause", headers=headers, json={"reason": "docs"})
            print("token, command without the intent header:", no_intent.status_code, no_intent.json()["code"])

            action = {**headers, "X-Perennial-Intent": "action"}
            paused = await client.post("/ops/api/queues/reports/pause", headers=action, json={"reason": "docs"})
            print("token, command with the intent header:", paused.status_code, paused.json()["outcome"])
            resumed = await client.post("/ops/api/queues/reports/resume", headers=action, json={"reason": "docs"})
            print("resume:", resumed.status_code, resumed.json()["outcome"])


asyncio.run(main())
```

```text
no token: 403 NOT_AUTHORIZED
token, read: 200
token, command without the intent header: 403 INTENT_HEADER_MISSING
token, command with the intent header: 200 APPLIED
resume: 200 APPLIED
```


## Paths

The UI app reads the mount path from the `root_path` of the ASGI scope. A site that mounts it at `/ops` serves the page at `/ops/`, the API at `/ops/api/...` and the fleet metrics at `/ops/metrics`. The mount path begins with exactly one `/`, and it has no `//`, `\`, `?`, `#`, control character, `.` or `..` segment. Another mount path is refused with status 400, because the page would load its script from another place. The table lists the main paths. Each other GET path under `/api/` is a read too, so a proxy that filters by path allows every GET path under `/api/`.

| Path | Method | Access |
|------|--------|--------|
| `/` | GET | public, the page |
| `/runs/{id}` | GET | public, the page. It opens the [run of this address](/perennial/monitoring/web-ui-overview/#the-address-of-a-run) |
| `/api/meta` | GET | reports the version, the schema state, whether commands are on, and whether this viewer can act |
| `/api/tasks`, `/api/tasks/{id}` | GET | read |
| `/api/workflows`, `/api/workflows/{id}` | GET | read |
| `/api/quarantines`, `/api/run-limits`, `/api/run-limits/{name}/runs`, `/api/schedules`, `/api/queues`, `/api/workers`, `/api/workers/{id}/history`, `/api/health`, `/api/runs` | GET | read |
| `/api/events` | GET | read, server-sent events: one bounded window per request (at most 1,000 events) with ids, codes and positions only |
| `/metrics` | GET | read, the [fleet metrics](/perennial/observability/fleet-collector/) of the cluster in the Prometheus text format |
| `/api/tasks/{id}/cancel`, `/api/workflows/{id}/commands/{command}`, `/api/queues/{name}/{command}`, `/api/schedules/{name}/{command}`, `/api/workers/{id}/drain` | POST | command |

`GET /api/health` answers 200 when each check passes and 503 when one fails (`"status": "FAILING"`), so an uptime checker can read the status alone. Both have the checks in the body. A 503 with a `code` and no `checks` is a read that failed, for example with no database.

A page of `/api/tasks` with `task_name` or `origin` looks at 10,000 runs at most, also with `live_only=true`. It can hold fewer entries than `size`, or none, and still have a next page. Read on with `after=<next_cursor>` until `has_more` is `false`.

A query parameter such as `state`, `sort` or `owner` takes one of a closed set of values. Another value is refused with status 400 and the code `QUERY_VALUE_NOT_ACCEPTED`. The body names the parameter, the refused value and every accepted value:

```json
{
  "code": "QUERY_VALUE_NOT_ACCEPTED",
  "detail": "owner \"LOST\" is not accepted; accepted values: CODE, DATA",
  "parameter": "owner",
  "value": "LOST",
  "accepted": ["CODE", "DATA"]
}
```

Every other refusal has the fields `code` and `detail`.

The API writes the id of a run in the text form of the client: `tr_...` for a task run, `wr_...` for a workflow run, as `to_text()` of the id gives it. A path takes that text or the UUID of the run. The [address of a run](/perennial/monitoring/web-ui-overview/#the-address-of-a-run) in the page has the same text.

## Next Steps

- [Web UI Deployment](/perennial/monitoring/web-ui-deployment/): what the UI exposes, its headers and limits.
- [Deploy Checklist](/perennial/operations/deploy-checklist/): the settings to check before production.
