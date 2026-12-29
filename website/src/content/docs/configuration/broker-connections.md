---
title: Database Connections
section: python
summary: Which connections Perennial opens itself, which connections are yours (the driver connection of a caller transaction), and the drivers that Perennial accepts for the latter.
related: [broker-config, remote-postgres, ../operations/send-in-your-transaction]
tags: [configuration, connections, drivers, psycopg, asyncpg, sqlalchemy]
---

# Database Connections

A process that uses Perennial holds two kinds of database connection. Perennial opens the first kind. Your code opens the second kind.

## The Connections of Perennial

The core of Perennial opens its own connections to the Perennial database: the pool of the app (`Database.pool_size`), and for a worker the [connections of the worker](/perennial/workers/worker-architecture/#connections-of-a-worker). Perennial uses no Python database driver for them. `import perennial` opens no connection and starts no thread. A connection opens at the first call that needs it, or when a worker starts.

Set the size and the time limits of these connections with [`Database`](/perennial/configuration/broker-config/). `perennial check app:app --live` compares the connections of one worker of this build with the limit of the server (`CONNECTIONS_ABOVE_SERVER_LIMIT`).

## psycopg and libpq

Perennial needs no libpq for its own connections. A driver matters only for a connection of your own that you pass to a caller transaction.

## Your Connection in a Caller Transaction

`app.transaction(connection)` takes an open transaction of your driver and adds Perennial calls to it, so that a send, a start or a signal commits or rolls back with your own SQL. See [Send in Your Transaction](/perennial/operations/send-in-your-transaction/).

Perennial runs its statements through the connection in the dialect of the driver. It supports:

| Driver | Connection type | Used with |
|--------|-----------------|-----------|
| psycopg 3 | `psycopg.AsyncConnection` | `AsyncPerennial` |
| psycopg 3 | `psycopg.Connection` | `Perennial` |
| asyncpg | `asyncpg.Connection` | `AsyncPerennial` |
| SQLAlchemy 2 | `AsyncConnection` | `AsyncPerennial` |
| SQLAlchemy 2 | `Connection` | `Perennial` |

Install the driver that your own code uses. Perennial lists `psycopg` and `sqlalchemy` as dependencies. `pip install "perennial-engine[pg-binary]"` installs psycopg with its own libpq.

## Next Steps

- [Database Config](/perennial/configuration/broker-config/)
- [Send in Your Transaction](/perennial/operations/send-in-your-transaction/)
