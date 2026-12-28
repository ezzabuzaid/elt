# infra

The local services of the workspace, in `infra/docker-compose.yml`: the Postgres warehouse that the Google app loads, an optional MCP server that reads it as the reader role, a SQL Server for the SQL Server source, and Grafana with the crawl dashboard of [web-opentelemetry](../packages/sources/web/opentelemetry/README.md). The Postgres destination itself is in [elt-postgresql](../packages/destinations/postgresql/README.md).

## Commands

```sh
npx nx run infra:up               # start the warehouse and its MCP server
npx nx run infra:reset            # delete the volumes, then start again
npx nx run infra:down-warehouse   # stop the warehouse, keep SQL Server running
npx nx run infra:up-sqlserver     # start SQL Server (profile sqlserver)
npx nx run infra:down-sqlserver   # stop SQL Server
npx nx run infra:up-otel          # start Grafana and its OTLP collector (profile otel)
npx nx run infra:down-otel        # stop them
npx nx run infra:down             # stop and remove all services
```

| Service         | Image                                                       | Port                                                          |
| --------------- | ----------------------------------------------------------- | ------------------------------------------------------------- |
| `warehouse`     | `postgres:18`                                               | `127.0.0.1:55432`                                             |
| `warehouse-mcp` | `crystaldba/postgres-mcp:0.3.0`                             | `127.0.0.1:8000`                                              |
| `sqlserver`     | `mcr.microsoft.com/mssql/server:2022-latest`, `linux/amd64` | `127.0.0.1:51433`                                             |
| `otel`          | `grafana/otel-lgtm:0.39.0`                                  | `127.0.0.1:3000` (Grafana), `127.0.0.1:4318` (OTLP over HTTP) |

Microsoft publishes the SQL Server image only for amd64, so on Apple silicon it runs emulated. It is in the `sqlserver` profile, so `infra:up` starts only the warehouse.

`otel` is Grafana, Prometheus, Tempo and Loki behind one OpenTelemetry Collector, in the `otel` profile. A host sends OTLP to port 4318. Grafana provisions the dashboards of `packages/sources/web/opentelemetry/dashboards` through `infra/otel/dashboards.yaml`, and opens without a login. The stack keeps its data in the `otel` volume. `infra:down` removes this container too.

## The warehouse

The Google app loads into the `warehouse` database. At start it applies `warehouse`, the declaration of elt-postgresql, which holds the sync history views and `catalog` in `marts`; its pipeline only checks them. Each copy names its reader view in `marts` after the source and the stream; elt-postgresql keeps the raw table of the view in `_warehouse`.

```text
warehouse database
├── _warehouse              raw tables, their histories, the checkpoints (zukhruf_checkpoints, zukhruf_checkpoint_states), the numbering and the sync history, loaded by elt-postgresql; readers read only the numbering
├── marts                   documented reader views, one prefix per source
└── public                  revoked from PUBLIC
roles: warehouse (loads, owns the database) · agent_reader (reads marts only)
```

### Roles and privileges

The privileges are the barrier.

- `warehouse` logs in, owns the `warehouse` database, keeps elt's tables in `_warehouse` and publishes its views in `marts`.
- `agent_reader` has `CONNECT` on the database, `USAGE` on `marts` and `SELECT` on its relations, and, once a host calls `grantReading` for it, `SELECT` on the commit numbering in `_warehouse`. It has nothing else. It has no `TEMP`, no `CREATE`, and no access to the other tables of `_warehouse`. Views run with the rights of their owner.
- `agent_reader` is `NOINHERIT`, with a limit of 5 connections.
- The settings of `agent_reader` are only defaults, because a session can change them: `default_transaction_read_only = on`, `statement_timeout = 30s`, `idle_in_transaction_session_timeout = 60s` and `search_path = marts`.

### The init scripts

The Postgres image runs the scripts in `infra/init` one time, when it makes the volume:

- `01-roles.sh` makes the roles `warehouse` and `agent_reader` and the database `warehouse`, in the `postgres` database. It reads the passwords from `WAREHOUSE_PASSWORD` and `AGENT_PASSWORD`.
- `02-marts.sh` runs `infra/init/marts/contract.sql` in the `warehouse` database. The contract revokes `PUBLIC` access to the database and to `public`, gives `agent_reader` `CONNECT`, makes `marts` owned by `warehouse`, gives `agent_reader` `USAGE` on `marts`, and sets default privileges so that each table and view that the `warehouse` role makes in `marts` is readable by `agent_reader`.
- No application code grants access to `marts`. A host whose readings run as `agent_reader` calls `grantReading(postgresSession(sql), 'agent_reader')` of elt-postgresql after it applies the warehouse declaration, which grants it the commit numbering in `_warehouse` and nothing else of it (`apps/proactive/src/main.ts`).
- To apply a changed contract, make the volume again with `npx nx run infra:reset`.
- The host makes `catalog` and the other views of the sync history when it applies the warehouse declaration of elt-postgresql. elt-postgresql makes each reader view with its table, at the first commit of the stream. A load whose table and view fit the stream does not replace the view. When the columns of the stream change, a load makes the view again (see [reader views](../packages/destinations/postgresql/README.md#reader-views)).

### Read the warehouse

- Use `psql` as `agent_reader`. MCP is optional.
- The explicitly invoked `query-warehouse` consumer finds the relations and their meanings in `marts.catalog`. It reads connected data only on request. It does not run pipelines, refresh data or manage connectors.
- The optional MCP server holds the password of the reader, runs each statement in a read-only transaction, refuses statements that would end it, and cancels each statement past 30 seconds. Version 0.3.0 is pinned, and it serves stdio or SSE only.
- The sync history relations and how to judge freshness are in [elt-postgresql](../packages/destinations/postgresql/README.md#sync-history).

### Live checks

Checked on 2026-09-24 against Postgres 18.3, first on a local Homebrew server. A run as the roles `warehouse` and `agent_reader` (not superusers), with reads through `postgres-mcp` 0.3.0 in restricted mode, showed three things:

- Raw schemas answer `permission denied`.
- `COMMIT; CREATE TABLE …` fails validation.
- A count of three billion rows is cancelled after 30 seconds.

Then the compose stack started on Docker Desktop 4.92.0. The init scripts made the two roles and the database, the `elt-postgresql` tests passed against it, and the MCP container answered as `agent_reader` with `search_path` `marts`: it refused `pg_authid`, refused a `COMMIT;` escape, and cancelled a long count at 30 seconds. A live load of `sc-domain:ezz.sh` into the compose warehouse then filled each view.
