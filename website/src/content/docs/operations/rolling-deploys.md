---
title: Rolling Deploys
section: shared
summary: Replace the workers of a running system with Kamal, Docker, Kubernetes or systemd and lose no work. The stop time of each tool against shutdown_wait_limit, what the health probes answer during a drain, the health URL for an uptime checker, and the restart policy after an operator drain.
related: [deploying-code-changes, deploy-checklist, ../workers/worker-architecture, ../observability/deployment, ../tasks/retry-policy]
tags: [operations, rolling deploy, kamal, docker, kubernetes, systemd, signals, SIGTERM, health, uptime, readiness]
---

# Rolling Deploys

A rolling deploy starts workers of the new build beside the old ones, and then stops the old ones. This page has the settings of each deploy tool. [Deploying Code Changes](/perennial/operations/deploying-code-changes/) has the rules for the code itself: run `perennial check app:app --live` first.

## What a Worker Does at a Stop Signal

`SIGTERM` and `SIGINT` start a drain, in the three clients:

1. The worker claims nothing more. A run that it claimed and did not begin goes back to the queue.
2. `GET /readyz` answers 503 and `GET /livez` still answers 200.
3. Each running body gets a stop request. A body that returns it gives its run back with no failure, and a worker claims it again.
4. The worker waits for the bodies that still run, at most `shutdown_wait_limit` (TypeScript `shutdownWaitLimit`): 25 s by default.
5. It ends the bodies that still run with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`, and the process exits with 0.

With a database that answers, the steps after the wait are short. A Python worker ended 0.16 to 0.49 s after the signal with no run or with runs of 100 ms, and 0.21 to 0.36 s after the end of the wait with bodies that ran on (48 stops, worker and database on one Linux server, 20 seats). When the database does not answer, a stop takes longer: at most 287 s with the default times. The worker logs that number at its start.

A second signal does not make the drain shorter. `SIGQUIT` is not handled: it ends the worker with no drain. When your image sets `STOPSIGNAL`, set it to `SIGTERM`.

## The One Rule

**The tool must wait longer than `shutdown_wait_limit`.** With the default of 25 s, give it at least 30 s.

| Tool | Setting | Default of the tool | With the default limit of 25 s |
|------|---------|---------------------|--------------------------------|
| Docker Engine 29 | `docker stop --timeout`, `docker run --stop-timeout` | 10 s | Raise it to 30 s |
| Docker Compose | `stop_grace_period` | 10 s | Raise it to 30 s |
| Kamal 2.13, an accessory | `options: stop-timeout` | 10 s | Raise it to 30 s |
| Kamal 2.13, a role with no proxy | `stop_timeout` | 30 s (its `drain_timeout`) | Fits |
| Kubernetes 1.38 | `terminationGracePeriodSeconds` | 30 s | Fits |
| systemd 263 | `TimeoutStopSec=` | 90 s | Fits |

- **Bodies that run longer than 25 s** end with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN` at a deploy. Raise `shutdown_wait_limit` above your longest body (at most 1 hour), and raise the stop time of the tool with it. Leave about 5 s between the two for the writes. A long stop time costs nothing when the work is short: the worker exits when its work ended.
- **What an early kill costs.** When the tool kills the worker first, nobody writes the end of a body that still runs. Another worker ends it with `ATTEMPT_LOST_WITH_WORKER` only 185 s to 310 s later with the default times, and a retry waits for that.
- **A database that does not answer.** The drain then takes longer than the limit, and a tool that waits 30 s kills the worker before it wrote its ends. To cover this case too, give the tool the number that the worker logs, 287 s with the default times.
- Both losses are codes of `PROCESS_LOSS_CODES`. An attempt that is lost runs again only when its retry policy names them. See [Deploy without Failed Attempts](/perennial/tasks/retry-policy/#deploy-without-failed-attempts).

### Run the Worker Below an Init Process

In a container, start the worker with `docker run --init`, `init: true` in Compose, or `tini` in the image. Linux drops a signal that the first process of a container has no handler for. The worker command has its handler only after its language runtime and the package are loaded, about 0.4 s in Python, and a Rust program has it from `serve` on. A `SIGTERM` in that time is lost, and the worker starts. Below an init process the signal ends the command.

## Turn the Health Probes On

The probes are off until the app sets a metrics port: Python `metrics=MetricsEndpoint(port=9464)`, TypeScript `metrics: { port: 9464 }`, Rust `.metrics(MetricsEndpoint::new(9464))`, each in `Telemetry`. They listen on `localhost` by default. A probe from outside of the container needs the host `0.0.0.0`. The endpoint has no authentication, so let only the prober reach it.

| State of the worker | `/livez` | `/readyz` |
|---------------------|----------|-----------|
| Starts | 200 | 503 |
| Claims work | 200 | 200 |
| Drains | 200 | 503 |
| Its claim loop is stuck | 503 | does not matter |

Use `/readyz` to decide whether a new worker serves. Use `/livez` to decide about a restart: a worker that drains is not ready, and a restart would cut its work.

## Kamal

Run the worker as a role. An accessory is stopped before its new container starts, so it has a gap at each deploy.

```yaml
deploy_timeout: 120
servers:
  worker:
    hosts: [192.0.2.10]
    cmd: perennial worker app:build_app
    stop_timeout: 30
    options:
      init: true
      health-cmd: "curl --fail --silent http://localhost:9464/readyz"
      health-interval: 2s
      health-retries: 30
```

- Kamal starts the new container, waits until it is healthy, and then stops the old one.
- With no `health-cmd`, Kamal takes a container that still runs after 7 s as healthy. A worker that cannot reach its database runs on for minutes, so the old worker would stop too early.
- `health-interval` is 30 s by default, and the first check comes after one interval. That is as long as the default `deploy_timeout`.
- The image needs `curl`, or another program that reads the URL.
- An accessory needs `options: { stop-timeout: 30, init: true }`. Kamal stops it with the 10 s of Docker otherwise.

Sources: [Kamal configuration](https://kamal-deploy.org/docs/configuration/overview/), [roles](https://kamal-deploy.org/docs/configuration/roles/) and [accessories](https://kamal-deploy.org/docs/configuration/accessories/), version 2.13.0.

## Docker and Compose

```yaml
services:
  worker:
    image: your-app:2.0
    command: ["perennial", "worker", "app:build_app"]
    init: true
    stop_grace_period: 30s
    restart: on-failure
    healthcheck:
      test: ["CMD", "curl", "--fail", "--silent", "http://localhost:9464/readyz"]
      interval: 5s
```

`docker compose up` stops the old container before it starts the new one. Run two services, or two projects, when a worker must serve at each moment.

Sources: [docker container stop](https://docs.docker.com/reference/cli/docker/container/stop/), [Compose services](https://docs.docker.com/reference/compose-file/services/), [HEALTHCHECK](https://docs.docker.com/reference/dockerfile/#healthcheck).

## Kubernetes

```yaml
spec:
  terminationGracePeriodSeconds: 30
  containers:
    - name: worker
      image: your-app:2.0
      command: ["perennial", "worker", "app:build_app"]
      livenessProbe:
        httpGet: { path: /livez, port: 9464 }
      readinessProbe:
        httpGet: { path: /readyz, port: 9464 }
```

- The `httpGet` probes come from outside of the pod: give the endpoint the host `0.0.0.0`.
- A Deployment goes on only when the new pod is ready.
- Kubernetes has no setting for an init process: put `tini` in the image, as its entry point.
- A worker needs no `preStop` hook. The time of a hook is a part of the grace period, so it shortens the drain.

Sources: [Pod termination](https://kubernetes.io/docs/concepts/workloads/pods/pod-termination/), [probes](https://kubernetes.io/docs/concepts/workloads/pods/probes/), version 1.38.

## systemd

```ini
[Service]
ExecStart=/srv/app/.venv/bin/perennial worker app:build_app
KillMode=mixed
TimeoutStopSec=90
Restart=on-failure
SuccessExitStatus=143
```

- `systemctl restart` stops the worker before it starts the new one. To roll, run two units and restart them one after the other.
- `SuccessExitStatus=143` is for a stop that comes before the app is loaded: the command then exits with 143.

Sources: [systemd.service](https://www.freedesktop.org/software/systemd/man/latest/systemd.service.html), [systemd.kill](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html), [systemd-system.conf](https://www.freedesktop.org/software/systemd/man/latest/systemd-system.conf.html), version 263.

## An Uptime Checker

| Question | What to check |
|----------|---------------|
| Is this worker stuck? | `GET /livez` of the worker. 503 means stuck. |
| Is the whole system healthy? | `GET <mount>/api/health` of the [web UI](/perennial/monitoring/web-ui-mount/): 200 when each check passes, 503 when one fails. |
| Does a run really get through? | A heartbeat: a scheduled task that requests the URL of the checker. It proves the scheduler, the claim and a worker in one. |

- Do not alert on `/readyz`. It is 503 in each drain, so each deploy would alert.
- `/api/health` is behind the `access` rule of the web UI. Let the checker send a header that your rule accepts. During a deploy, due work that no live worker serves fails the check `UNSERVED_ROUTES`, so give the checker a few tries before it alerts.
- Better Stack: a monitor of the type `status` expects a 2xx answer and can send request headers. A heartbeat has a `period` of at least 30 s and a `grace` time. Sources: [monitors](https://betterstack.com/docs/uptime/api/create-a-new-monitor/), [heartbeats](https://betterstack.com/docs/uptime/api/create-a-hearbeat/).

## After an Operator Drain

`app.ops.drain_worker(worker_id, reason=)` drains a worker from another process. The worker then exits with **0**, as after a signal. A tool that always restarts starts the **old** build again:

| Restart policy | After an operator drain |
|----------------|-------------------------|
| Docker `unless-stopped` (the default of a Kamal role) or `always` | The old build starts again |
| A Kubernetes Deployment | The old build starts again |
| Docker or systemd `on-failure` | The worker stays stopped |

So stop a worker with its tool in a deploy. Use `drain_worker` for a worker whose tool does not restart it after 0.
