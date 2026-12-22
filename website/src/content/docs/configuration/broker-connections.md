---
title: Database Connections
section: python
summary: Which connections horsies opens itself, which connections are yours (the driver connection of a caller transaction), and the drivers that horsies accepts for the latter.
related: [broker-config, remote-postgres, ../operations/send-in-your-transaction]
tags: [configuration, connections, drivers, psycopg, asyncpg, sqlalchemy]
---

# Database Connections

A process that uses horsies holds two kinds of database connection. horsies opens the first kind. Your code opens the second kind.

## The Connections of horsies

The core of horsies opens its own connections to the horsies database: the pool of the app (`Database.pool_size`), and for a worker the [connections of the worker](/horsies/workers/worker-architecture/#connections-of-a-worker). horsies uses no Python database driver for them. `import horsies` opens no connection and starts no thread. A connection opens at the first call that needs it, or when a worker starts.

Set the size and the time limits of these connections with [`Database`](/horsies/configuration/broker-config/). `horsies check app:app --live` compares the connections of one worker of this build with the limit of the server (`CONNECTIONS_ABOVE_SERVER_LIMIT`).

## psycopg and libpq

horsies needs no libpq for its own connections. A driver matters only for a connection of your own that you pass to a caller transaction.

## Your Connection in a Caller Transaction

`app.transaction(connection)` takes an open transaction of your driver and adds horsies calls to it, so that a send, a start or a signal commits or rolls back with your own SQL. See [Send in Your Transaction](/horsies/operations/send-in-your-transaction/).

horsies runs its statements through the connection in the dialect of the driver. It supports:

| Driver | Connection type | Used with |
|--------|-----------------|-----------|
| psycopg 3 | `psycopg.AsyncConnection` | `AsyncHorsies` |
| psycopg 3 | `psycopg.Connection` | `Horsies` |
| asyncpg | `asyncpg.Connection` | `AsyncHorsies` |
| SQLAlchemy 2 | `AsyncConnection` | `AsyncHorsies` |
| SQLAlchemy 2 | `Connection` | `Horsies` |

Install the driver that your own code uses. horsies lists `psycopg` and `sqlalchemy` as dependencies. `pip install "horsies[pg-binary]"` installs psycopg with its own libpq.

## Next Steps

- [Database Config](/horsies/configuration/broker-config/)
- [Send in Your Transaction](/horsies/operations/send-in-your-transaction/)
