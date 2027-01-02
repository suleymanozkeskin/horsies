---
title: Database TLS and Rights
section: shared
summary: What sslmode, sslrootcert and channel_binding check, the warning DATABASE_SERVER_IDENTITY_NOT_VERIFIED, the TLS inputs that Perennial refuses, and the rights that the database role needs - the same rules in each client.
related: [remote-postgres, ../operations/deployment-topology, ../operations/deploy-checklist, ../troubleshooting/pgbouncer]
tags: [configuration, database, tls, sslmode, sslrootcert, channel_binding, rights, role, security]
---

# Database TLS and Rights

The rules of this page are rules of the URL and of the core, so they are the same in the three clients. Only the place where a client takes the URL differs.

## Client Forms

| Item | Python | TypeScript | Rust |
|------|--------|------------|------|
| The URL of the Perennial database | `Database(url=)` | `database: { url }` | `Database::new(url)` |
| The direct URL behind a transaction pooler | `Database(pooler_session_url=)` | `database: { poolerSessionUrl }` | `Database::new(url).pooler_session_url(..)` |
| The URL of a separate app database | `app_databases=(AppDatabase(name, url=, relay_wake=),)` | `appDatabases: [{ name, url, relayWake }]` | `Config::app_database(AppDatabase::new(name, url, relay_wake))` |
| The session URL of a relay | `RelayWake.listen_on_session_url(url)` | `relayWake: { kind: "LISTEN_ON_SESSION_URL", url }` | `RelayWake::ListenOnSessionUrl(url)` |
| The live check | `perennial check <module:app> --live` | `perennial check ./setup.ts --live` | `<binary> check --live` |

## TLS

The parameter `sslmode` of the URL says what a connection checks. The meaning is that of libpq, and so is the default: a URL with no `sslmode` has `prefer`.

| `sslmode` | Encryption | Check of the server |
|-----------|------------|---------------------|
| `disable` | None. | None. |
| `allow` | TLS only when the server refuses plain text. | None in plain text. In TLS as `require`. |
| `prefer` (default) | TLS when the server offers it. After a refused or failed TLS attempt the connection goes on in plain text. | None in plain text. In TLS as `require`. |
| `require` | Always TLS. | None without a root certificate file. With one, as `verify-ca`. |
| `verify-ca` | Always TLS. | A trusted authority signed the certificate. The host name is not checked. |
| `verify-full` | Always TLS. | A trusted authority signed the certificate, and it is a certificate for the host name of the URL. |

Under `prefer`, a server certificate that the root certificate file does not sign makes the connection try again in plain text, as libpq does. `verify-full` refuses such a server.

**Set `verify-full` for each server that is not on the same machine.** With every other mode, and without `channel_binding=require`, a machine in the network path can take the place of the server. It then reads the password, and it reads and changes the inputs and the results of your runs. `require` encrypts the connection. It does not check the host name, and it checks the certificate only when a root certificate file exists.

The parameter `sslrootcert` names the trusted authorities:

- `sslrootcert=system`: the authorities that the operating system trusts. Use it when a public authority signed the certificate of the server. It makes `verify-full` the default, and each weaker `sslmode` is refused. A slim container image can lack these certificates, for example `node:*-slim` and `ubuntu`: the connection is then refused with `DATABASE_CONNECTION_SETTINGS_UNREADABLE`. Install the package `ca-certificates` in the image, or name a certificate file in the environment variable `SSL_CERT_FILE`.
- `sslrootcert=/path/to/ca.pem`: the file of your own authority, or the file that your database provider gives you.
- Not set: `~/.postgresql/root.crt`. When `verify-ca` or `verify-full` finds no such file, the connection is refused.

```text
postgresql://perennial:<password>@db.example.com/perennial?sslmode=verify-full&sslrootcert=/etc/perennial/ca.pem
```

Each client takes the URL as it is: see [Client Forms](#client-forms).

**A refused certificate** gives the code `DATABASE_SERVER_CERTIFICATE_REFUSED`: no trusted authority signed the certificate, it is a certificate for another host name, or the time is outside its validity. The detail names the cause. A new try cannot repair it, so a worker ends at its start and does not wait for the database. Correct the `sslrootcert` or the host name of the URL, or the certificate of the server.

**`channel_binding=require`** is the other setting that proves the server, and many managed databases put it in the URL that they give you. It accepts only a login with `scram-sha-256` that is bound to the certificate of the TLS connection. In that login the server shows that it holds the stored keys of the user, and no input and no result is sent before. So a machine in the network path cannot take the place of the server, and it cannot pass the login on. The server must offer channel binding; a login of another kind is refused. The default is `prefer`: channel binding when the server offers it, and a login without it when it does not. `verify-full` stays the stronger choice: it refuses a false server before the login begins.

**The warning.** When a URL names a server that is not local, with an `sslmode` below `verify-full` and without `channel_binding=require`, `perennial check --live` gives the finding `DATABASE_SERVER_IDENTITY_NOT_VERIFIED`, and a worker logs the same line before it connects. Both look at the URL of the Perennial database, at its direct URL behind a pooler, and at the URL of each separate app database. They do not look at the session URL of a relay (see [Client Forms](#client-forms)): give that URL `sslmode=verify-full` too. A Unix socket, `localhost` and a loopback address are local. A database in another container is not local. Nothing is refused, but a finding makes `check --live` exit with 7 in place of 0.

**A pooler or a tunnel on the same machine** counts as a local server. Perennial sees only its own connection to the pooler. The way from the pooler to the database has its own TLS settings, for example `server_tls_sslmode` of PgBouncer: set them there.

**TLS inputs that Perennial refuses.** Where libpq would act and Perennial cannot, Perennial refuses the connection and names the cause. It refuses the URL parameters `sslpassword`, `sslcrl`, `sslcrldir`, `sslsni`, `sslcompression`, `sslcertmode`, `ssl_min_protocol_version`, `ssl_max_protocol_version` and `requiressl` ("Perennial does not support this libpq parameter"). It also refuses an encrypted client key, a file that the URL names and that cannot be read, and a file `~/.postgresql/root.crl` beside the root certificate file that the connection uses: libpq would apply that file, and Perennial does not support certificate revocation lists. Remove the parameter or the file.

## Rights of the Database Role

- The first worker creates the schema `perennial`. Its role needs the right `CREATE` on the database. Or an administrator creates an empty schema `perennial` in which this role can create objects. The worker then installs into that schema.
- A worker creates, attaches, detaches and drops partitions while it runs. PostgreSQL gives these rights to the owner of a table. So connect all workers with the role that installed the schema.
- Another role that may create objects in a schema of the search path of a Perennial connection cannot change what Perennial runs. Each function of Perennial binds `search_path` to `perennial, pg_temp`, or it names each object with `perennial.` and each built-in that another schema could take over with `pg_catalog.`. So do the statements that Perennial sends behind a transaction pooler and in your own transaction. See [Database Schema](/perennial/internals/database-schema/). 0.9.0 does not do this: on 0.9.0, take the right `CREATE` on each schema of that path from the other roles.
- A statement that the server refuses for a missing right gives a `DeployError` with the code `DATABASE_PERMISSION_DENIED`.
- An error with the statement name `create_and_attach_period_leaf` or `create_and_attach_class_partition` comes from the creation of a partition. The rest of the error names the cause that the server gave, for example a missing right.

## Next Steps

- [Remote PostgreSQL](/perennial/configuration/remote-postgres/): the server settings that the live check reads.
- [Deploy Checklist](/perennial/operations/deploy-checklist/): the settings to check before production.
- [PgBouncer](/perennial/troubleshooting/pgbouncer/): a transaction pooler before the database.
