# @eltjs/source-microsoft-sql-server

An ELT source for one SQL Server database. Each user table that the login can read becomes a stream named `<schema>.<table>`. The source needs SQL Server 2016 or later, Azure SQL Database or Azure SQL Managed Instance.

The words in this README have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md).

```ts
import { SemaphoreSlim } from '@zukhruf/async';
import postgres from 'postgres';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  PostgresDestination,
  PostgresSyncHistory,
  postgresSession,
  warehouse,
} from '@eltjs/elt-postgresql';
import { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';
import { SqlServerSource } from '@eltjs/source-microsoft-sql-server/sql-server-source';

const url = 'postgres://warehouse:warehouse@127.0.0.1:55432/warehouse';
// The host applies the warehouse declaration before the first pass.
const sql = postgres(url, { max: 1 });
await warehouse.apply(postgresSession(sql), { rows: 'keep' });
await sql.end();

const database = new SqlServerDatabase(
  'Server=sql.example.com,1433;Database=shop;User Id=reader;Password=...;Encrypt=true',
);
const source = new SqlServerSource(database);
const destination = new PostgresDestination({ url });

await new Pipeline({
  clock: globalThis,
  history: new PostgresSyncHistory({ url }),
  connections: [
    new Connection({
      name: 'sql-server',
      source,
      destination,
      steps: [
        new Copy({ name: 'dbo.orders' }, destination.table('shop_dbo.orders'), {
          id: `${source.identity}/dbo.orders`,
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
        new Copy({ name: 'dbo.notes' }, destination.table('shop_dbo.notes'), {
          id: `${source.identity}/dbo.notes`,
          syncMode: 'full_refresh',
          destinationSyncMode: 'overwrite',
        }),
      ],
    }),
  ],
  admission: new SemaphoreSlim(1),
}).run();
```

## How to use it

1. Make a `SqlServerDatabase` from the parts of a login (`server`, `port`, `database`, `user`, `password`) or from an ADO.NET connection string, which `SqlServerDataSource` of `@zukhruf/sql` reads with the parser of [mssql](https://github.com/tediousjs/node-mssql). It does not read an `mssql://` URL. A password that holds `;` or braces gets to the server only through the parts (see the [SDK](../../../sdks/microsoft/sql-server/README.md)).
   The address must name the database: `database` of the parts, or `Database=` (`Initial Catalog=`) of a connection string. The identity of the source is `sql-server:<that name>`, so the source refuses an address that names none.
2. Make the source with `new SqlServerSource(database)`, or `new SqlServerSource(database, { pollIntervalMs })` to set how long a watch waits between two checks (see [Watching](#watching)). It does no I/O. The streams are the tables of the database, so the pipeline asks the source to `discover({ signal })` at the start of each run and each watch, within 10 minutes ([elt ADR 0048](../../../elt/docs/adr/0048-a-copy-names-its-stream-and-the-pipeline-discovers-each-source-at-the-start-of-each-run-within-a-limit.md)). Discovery checks that `DB_NAME()` gives the name of the address, letter case included, and fails with `SqlServerDatabaseNameError`, a `config` failure, when it does not ([ADR 0009](./docs/adr/0009-the-identity-comes-from-the-address-and-discovery-checks-it-against-db-name.md)). An open `TRUNCATE` or `ALTER` of any table blocks the queries of discovery, and a server that stops sending stops them, until the limit aborts the signal. When it aborts, discovery cancels its queries on the server, closes its connections and fails with the reason of the signal. When the server sends nothing, discovery can fail some seconds after the signal: the driver has 5 seconds to cancel a query and 15 seconds to connect. SQL Server can miss a cancel that reaches it in the first millisecond of a query: then discovery fails 5 seconds after the signal, when the driver closes the connection, and the query stays on the server until it ends (backlog #8000). `SqlServerDataSource` checks only the socket of a connection before it lends it, and the signal ends each wait for a connection.
3. Declare one `Copy` for each table that you load, by its name `<schema>.<table>`:
   - A table with a key gets an incremental `append_dedup` copy: the source reads it by Change Tracking, rowversion or snapshot.
   - A table with no key gets a full-refresh `overwrite` copy.
   - The ID of each copy is `<source identity>/<schema>.<table>`, for example `sql-server:shop/dbo.orders`: write it as `` `${source.identity}/dbo.orders` ``. Copy IDs must be different across a pipeline. Thus two databases that each have a table with the same name can be in one pipeline. See [ADR 0004](./docs/adr/0004-a-copy-id-carries-the-source-identity.md).
   - A copy whose name the database has no readable table of fails alone, as `config`, with `Unknown stream: <name>`, and the other copies read. The sync history records the copy by its name.
4. Connect the copies to a destination through `Connection` and `Pipeline`. The target of each copy names its reader view in `marts` for Postgres, so a prefix such as `shop_` keeps the tables of two databases apart. The [naming rule](../../../elt/README.md#names) turns `shop_dbo.orders` into a name that Postgres can hold.

`@eltjs/sdk-microsoft-sql-server` owns the database: the login, discovery, exact reads, Change Tracking and the values that a watch reads. The source owns the streams, their schemas and the sync strategy. The SDK and the source hold no configuration from environment variables or for a standalone app.

A table whose columns changed gets to the pipeline as a stream whose fields changed. The copy keeps its rows and its checkpoint, and the destination changes its table in place (see shape changes in [elt](../../../elt/README.md#shape-changes)). The source fills in a field that the table gained. See the sync strategies.

## Access

A read-only login is sufficient: `db_datareader`, and `VIEW CHANGE TRACKING` on each tracked table whose changes and deletions it must read. You do not have to enable a feature on the server. The source uses Change Tracking and snapshot isolation where an administrator turned them on. It reads every other table by its rowversion, by snapshot or fully.

`VIEW SERVER STATE` (`VIEW DATABASE STATE` on Azure SQL Database) is optional. With it, a watch sees each write to a table that the source reads by snapshot or fully, also to a column with no statistics. See [Watching](#watching).

- The errors are the classes of `@zukhruf/sql/sqlserver`. A server that cannot be reached fails with `SqlServerDatabaseNotReachableError`: it is down, it restarts or fails over, or its address is wrong. This is a `system` failure, so the next check of a watch can succeed. A session that the server or the network ended during a read fails with `SqlServerConnectionClosedError`, a KILL of the session included, and so does a read that got no row for too long. This is a `transient` failure: `run()` tries the read again on a new connection, and the next check of a watch reads it again. The request was already sent, so no layer sends it again on the same connection.
- A read that waits for the server checks each hour that rows still arrive. A read that got no row from one check to the next fails, so a server that stopped sending fails its read within two hours. A slow read that keeps getting rows does not fail. A stop ends a read at once, also when the server sends nothing. The driver then has 5 seconds to cancel the statement.
- A login that the server refuses fails with `SqlServerAuthenticationFailedError` (18456): the credentials are wrong or the login is disabled. This is a `config` failure, which the user must fix. It is the same when the pool opens a new connection during a read or a watch. The class comes from the first message of the login, so a login that SQL Server refuses while it fails over or is busy (4060, 10928, 10929, 40197, 40501, 40613), also when SQL Server follows it with 18456, is a `system` failure. A database that is offline gives 4060, and so does a database name that does not exist: SQL Server does not tell them apart, so a wrong name fails as `system` and the watch tries again.
- No error names the credentials.
- A column that the login cannot read (a column-level `DENY`) is left out, and the table's description names it. A primary key with such a column identifies nothing, so its table reads fully.
- A table with no readable column is not a stream.
- A grant revoked during a run fails only the stream of that table, with `SqlServerPermissionDeniedError`, whose message names the permission and the object (`The SELECT permission was denied on the object 'orders'`, also for `VIEW CHANGE TRACKING`). A `SELECT` revoked or denied before a run hides the table from that run's discovery: its copy fails alone, as `config`, with `Unknown stream: <schema>.<table>`, and the other copies read. SQL Server shows a login only the tables that it has a permission on, so the source cannot tell a hidden table from a table that does not exist, and the error cannot name the grant.
- Columns under dynamic data masking load as the login reads them: masked, unless the login has `UNMASK`. Their description says so.

## Streams

Discovery lists `sys.tables`: user tables. It does not list views, system tables, external tables, or the change tables that CDC keeps in `cdc`.

- A column of an alias type (`CREATE TYPE ... FROM nvarchar(20)`) reads as the system type that it is built on, also when the login cannot see the alias type.
- The stream key is the table's primary key in key order, plus the `_type` field of a `sql_variant` key column.
- Descriptions come from `MS_Description` extended properties. When a column has none, the source makes one from the name and the type of the column. The table's description also tells how the stream reads the table, and which grant would let it read only changes.

| SQL Server                                                                                 | Field                                                                                                               |
| ------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------- |
| `tinyint`, `smallint`, `int`                                                               | `integer`                                                                                                           |
| `bigint`, `rowversion`                                                                     | `int64`                                                                                                             |
| `bit`                                                                                      | `boolean`                                                                                                           |
| `real`, `float`                                                                            | `number` (the IEEE value, exactly)                                                                                  |
| `decimal(p, s)`, `numeric(p, s)`                                                           | `decimal`, precision `p`, scale `s`                                                                                 |
| `money`, `smallmoney`                                                                      | `decimal` (19, 4) and (10, 4)                                                                                       |
| `date`                                                                                     | `date`                                                                                                              |
| `datetime2(p)`, `datetime`, `smalldatetime`                                                | `date-time-local`, precision `p`, 3 and 0                                                                           |
| `datetimeoffset(p)`                                                                        | `date-time`, precision `p`: the UTC instant; beside it `<column>_offset`, the offset it was written with in minutes |
| `time(p)`                                                                                  | `time-local`, precision `p`                                                                                         |
| `char`, `varchar`, `nchar`, `nvarchar`, `text`, `ntext`, `xml`, `uniqueidentifier`, `json` | `string` (a uniqueidentifier in upper case)                                                                         |
| `hierarchyid`                                                                              | `string`, its path (`/1/2/`)                                                                                        |
| `geography`, `geometry`                                                                    | `string`, `SRID=<id>;` then the shape as text with its Z and M (`SRID=4326;POINT (-122.349 47.651 10 3)`)           |
| `sql_variant`                                                                              | `string`, the value as text; beside it `<column>_type`, its base type                                               |
| `binary`, `varbinary`, `image`, CLR types                                                  | `string`, base64                                                                                                    |

The formats are the string formats of [elt](../../../elt/README.md#string-formats). The driver gives `decimal` and `money` as JavaScript numbers and `datetime2` as a millisecond `Date`, and it drops the offset of a `datetimeoffset`. Thus the source selects each such column as the text that SQL Server spells, and decodes it into its canonical form. See [ADR 0002](./docs/adr/0002-each-column-is-read-as-the-text-that-sql-server-spells.md).

When a column of the table already has the name `<column>_offset` or `<column>_type`, the added field gets the next free name: `_1`, then `_2`. The description of the column names the field that holds its offset. See [ADR 0003](./docs/adr/0003-an-added-field-takes-the-next-free-name.md).

## Sync strategies

Discovery selects how each table reads. Each table reads with the first strategy that it can use:

| Strategy        | When                                                                   | Copy                          |
| --------------- | ---------------------------------------------------------------------- | ----------------------------- |
| Change Tracking | the table has a key, tracks changes, and the login can see its changes | `incremental`, `append_dedup` |
| Rowversion      | the table has a key and a `rowversion` column                          | `incremental`, `append_dedup` |
| Snapshot        | all other tables that have a key                                       | `incremental`, `append_dedup` |
| Full refresh    | the table has no key                                                   | `full_refresh`, `overwrite`   |

**Change Tracking** is for a keyed table that tracks changes, when the login has `VIEW CHANGE TRACKING`.

- The first read loads every row, 10,000 rows for each checkpoint, in primary key order. It starts from the position in the table's change history that it read before it began. A load that fails continues after its last checkpoint.
- Later reads apply each key that changed since: its row as it is now, or a `DELETE`.
- With `ALLOW_SNAPSHOT_ISOLATION` on, the position, the check and the changes come from one short snapshot transaction for each table. Without it, the source reads the position first. Thus a change made during the read is read again the next time, and the source checks the history again after the read.

**Rowversion** is for a keyed table with a `rowversion` column.

- Each read takes the rows above the last rowversion that it read, and below `MIN_ACTIVE_ROWVERSION()`. Thus a row that a transaction still writes waits for a later read.
- The source does not see deletions. A deleted row stays loaded.
- Its state records the columns that it read. A column that the table gained changes no rowversion. Thus the next read starts again from the first row, and keeps what is loaded.

**Snapshot** is for a keyed table with no Change Tracking that the login can read and no `rowversion` column. It is a snapshot stream of [elt](../../../elt/CONTEXT.md):

- Each read takes every row. The copy compares the rows with the snapshot in its checkpoint, writes each row that is new or changed, and deletes each row whose key the read did not give. The read gives every row, so a key that it does not give was deleted: the stream declares `listsEveryRow`, and the diff judges under the `ClosedWorld` deletion policy.
- A read that fails deletes nothing.
- A full-refresh copy of the stream replaces its target with every row.

**Full refresh** is for a table with no key, or with a key that the login cannot read in full. Each read takes every row, and the copy replaces its target.

A position in a table's change history is a Change Tracking version and the table's tracking generation. The generation is the table's `begin_version`, which a `TRUNCATE` moves to the current version, and the creation time of its change table, which enabling tracking again makes new. See [ADR 0001](./docs/adr/0001-a-change-tracking-position-carries-the-tracking-generation.md).

- The history no longer covers a saved position when the position is below the table's minimum valid version, ahead of the database's current version, of a different generation, or at the version where its generation began. The stream then sends `RESET` and loads every row again into a hidden target, which replaces the table when the stream ends (see resets in [elt](../../../elt/README.md#resets)).
- The stream does the same for a column that the table gained since the state was saved, because Change Tracking reports no change for the rows to which it was added.
- The generation finds the case that the minimum valid version cannot find: a truncate just after a sync, with no change between them, leaves the minimum valid version equal to the saved one.
- A truncate moves the generation to the current version. When the generation began at the saved version, a truncate leaves it as it was. Thus such a position can show no truncate, and the stream loads every row again.

Pages compare the full primary key as a tuple. Each part is cast to the declared type and collation of its column. Thus a page does not skip or repeat rows that have the same leading key value, and a `varchar` key under a SQL collation orders as the column sorts.

## Watching

The source gives elt's pipeline one change signal for each stream, checked every `pollIntervalMs` (elt ADR 0020). The interval is 30 seconds when the host does not give it: each check runs up to four queries, three of which read the metadata of every table, so a watch finds a change within half a minute and leaves the server alone for the rest of it. A host that needs a change sooner, such as its tests, gives a shorter interval, as Debezium's `poll.interval.ms` does. It must be a whole number of milliseconds of at least one, else the constructor throws a `TypeError`. The watch waits the interval after a check ends, so two checks never overlap, and the 10 seconds of one check do not depend on the interval. The first check opens one session for the watch, and the pipeline closes it when the watch stops. Each sync strategy names the gauges of its stream, and the gauges of one stream are one group. On each check, each collector reads the values of all tables in one query, and the database version gives the Change Tracking version and the last rowversion in one query. A check wakes a stream when one gauge of its group changed. The first check wakes every stream. A check that wakes no stream makes no pass.

| Sync strategy             | Gauges                                                             |
| ------------------------- | ------------------------------------------------------------------ |
| Change Tracking           | the Change Tracking version, the row count                         |
| Rowversion                | the last rowversion                                                |
| Snapshot and full refresh | the statistics, the row count, the last write (optional), the hour |

- **The Change Tracking version** (`CHANGE_TRACKING_CURRENT_VERSION()`) of the database, one gauge for all streams. A change to a tracked table moves it, in the transaction of the change. A `TRUNCATE` does not move it.
- **The last rowversion** (`@@DBTS`) of the database, one gauge for all streams. An insert or an update of a row with a `rowversion` column moves it.
- **The statistics** of the table (`sys.dm_db_stats_properties`): their count, the rows changed in their columns, and the time of their last refresh. An insert, a delete, a `TRUNCATE` or an update of a column with statistics moves it. A restart keeps it. A refresh of statistics sets the count to 0 and changes the time. `db_datareader` can read it.
- **The row count** of the table (`sys.partitions`). An insert, a delete or a `TRUNCATE` moves it, also when SQL Server has not built the statistics of the table. An update does not move it. `db_datareader` can read it. A Change Tracking stream watches it for a `TRUNCATE`. A `TRUNCATE` of an empty table moves nothing, and it removes nothing.
- **The last write** of the table (`sys.dm_db_index_usage_stats`): the writes and the time of the last write. Each insert, update or delete moves it, also of a column with no statistics. A `TRUNCATE` does not move it. Discovery reads it one time. When the login cannot read it, the streams do not use it, and their description names the grant.
- **The hour**: a period of one hour, the number of whole hours since the watch started. Each hour, it wakes the streams again, and the read finds a change that the other gauges did not see.

The statistics, the row count and the last write are collectors: one key for each table, by its quoted name. A table that a collector does not give, for example a table dropped after discovery, changed, so its stream wakes and its read fails.

The queries of the statistics, the row count and the last write read the metadata of every table, so an open `TRUNCATE` or `ALTER` of any table blocks them. Each of these queries waits 2 seconds for a lock. When it waits longer, SQL Server stops it, and the check gives no news for that query: it gives the values that the query read at its last check, so no stream fails and no stream wakes because of that query. The other gauges of the check still wake their streams, for example the last rowversion. The next check, one interval later, reads the query again, and when the lock has ended, it wakes each stream whose values changed. Only the first check of a watch has no values to give: there, a query that waits too long for a lock fails the streams of its gauge with `SqlServerLockTimeoutError`. See [ADR 0008](./docs/adr/0008-a-check-whose-query-waits-too-long-for-a-lock-gives-no-news.md).

The queries of one check have 10 seconds. At 10 seconds the check cancels each query of the statistics, the row count and the last write that still runs, so no query of the check stays on the server. Each read that still waits at 10 seconds fails at once with an error that names what it waited on and for how long, for example `timed out in statistics after 10000 ms`. What it waited on is `open` (the login of the session), `statistics`, `rowCounts`, `lastWrites` or `version`. The cause of the error is the `TimeoutError` of the check. The sync history records the message as the error of each stream of the gauge. See [ADR 0007](./docs/adr/0007-a-check-that-times-out-names-what-each-read-waited-on.md). When a gauge fails, for example because its query took longer or a restart of the SQL Server engine dropped the connection, the streams of the gauge fail, as a `transient` failure for a dropped connection and as a `system` failure otherwise, and the next check reads the gauge again. When that check reads the gauge, its streams load again. The other streams keep loading. A server that cannot be reached at the first check leaves the session closed, and the next check opens it again. A login that the server refuses fails every stream as `config`, and the pipeline reads the gauges no more in this watch.

The database is current whenever the source reads it, so the source gives no `currentAsOf`.

## Limitations

- Rowversion tables do not see deletions. A deleted row stays.
- Without the last write, an update of a column with no statistics loads only at the next hour.
- While another session holds a lock on any table for longer than 2 seconds, for example in an open `TRUNCATE` or `ALTER`, a check sees no change of the statistics, the row count or the last write of any table, and the sync history shows no failed check. The streams wake at the first check after the lock ends. During a lock that does not end, only the hour and the database versions wake streams.
- SQL Server builds the statistics of a table when a query first needs them. Until then, they count nothing. In a table that no query has read by a column since it was created empty, an insert or a delete moves the row count, and an update waits for the last write or the hour. A table with no key and no index has no statistics at all, so the same is true for it.
- The source does not read CDC (backlog #2315).
- The source discovers tables only, not views (backlog #3253).
- A Change Tracking stream whose position is at the version where its generation began loads every row again at each read, until a tracked change in the database moves the version. Tracking turned on after the last tracked change, and a truncate with no tracked change after it, give such a position. The count of the statistics moves on a truncate, but each tracked change and each refresh of statistics also move it. Thus it cannot show that the table was truncated.
- A single value longer than the longest JavaScript string (about 512 million characters) fails its stream.

## Live checks

Run on 2026-10-06 against SQL Server 2022 CU27 (16.0.4295.3) Developer, in the compose `sqlserver` service on linux/amd64, emulated on Apple silicon, through mssql 12.7.4 and tedious 20.3.3:

- Style 126 leaves out a zero fraction (`2025-01-02T03:04:05`) and keeps every digit of any other fraction (`.1200000`). `time(p)` keeps exactly `p` digits. Style 2 spells money with four digits.
- `CHANGE_TRACKING_MIN_VALID_VERSION` gives 0, not NULL, to a login without `VIEW CHANGE TRACKING`. The `CHANGETABLE` read of that login fails with error 229. `sys.change_tracking_tables` and `MS_Description` stay visible to `db_datareader`.
- `TRUNCATE` sets the table's minimum valid version and `begin_version` to the current version. Enabling tracking again makes a new `create_date` for the change table in `sys.internal_tables`, which `VIEW CHANGE TRACKING` makes visible.
- A column-level `DENY` makes `HAS_PERMS_BY_NAME` report the full table as not readable. Thus the source checks readability for each column. A column of an alias type that the login cannot see disappears from an inner join with `sys.types`.
- A key bound as an `nvarchar` parameter and compared with a `varchar` column under `SQL_Latin1_General_CP1_CI_AS` skips rows (`co-op` before `Coat`): the two sort hyphens differently.
- `varbinary` keys ignore zero bytes at the end (`0x00`, `0x0000` and `0x` are one key).
- tedious 20.0.0 refused to connect to an IP address over TLS. 20.3.3 connects.
- `sql_variant` text under style 126 keeps times exact. Floating point needs style 3 for 17 digits.
- An end-to-end check of the source and the pipeline loaded a seeded database, read by a `db_datareader` login. On a second run, it wrote nothing to the Change Tracking and rowversion tables. On a third run, it applied an update, a deletion, a truncate and an added column.

Run on 2026-11-04 against three Azure SQL databases (General Purpose, Gen5), read only:

- `sys.dm_db_index_usage_stats` gave the time of the last write to a table to the second of its `updatedAt` column. It also gave a write on 2026-10-29 to a table whose `DateUpdated` column the write did not change. It was empty for writes before the last restart of the engine, and the three engines restarted within 9 days.
- `sys.dm_db_log_stats` moved its last log position in 15 seconds with no write by a user, so it is no signal of a table.

Run on 2026-11-06 against SQL Server 2022 in a container, through a `db_datareader` login and a login with more grants:

- A restart cleared the last writes and the row counts of `sys.dm_db_index_operational_stats`, and kept the count of `sys.dm_db_stats_properties`.
- A `TRUNCATE` moved neither the last write nor the row counts. It moved the count of the statistics.
- An update of 100 rows in a column with no statistics did not move the count of the statistics. `UPDATE STATISTICS` set the count to 0 and changed the time of the refresh.
- An `UPDATE` of no row and an `UPDATE` that was rolled back moved the last write.
- `db_datareader` could read the count of the statistics and the row counts of `sys.partitions`, and got error 297 for the last writes and the row counts of `sys.dm_db_index_operational_stats`.
- Statistics that an index created on an empty table made had no count and no time of refresh until `UPDATE STATISTICS` built them. Rows inserted before then moved only the row count.
- `CHECKSUM_AGG(BINARY_CHECKSUM(*))` read every page of the table. It did not change for a value changed from `' !'` to `''Q'`, for two rows that swapped a value, or for two equal rows added to a table with no key. A SHA-256 hash of each row found all three.

Run on 2026-11-07 against SQL Server 2022 in a container:

- A `TRUNCATE` of a tracked table with rows did not move `CHANGE_TRACKING_CURRENT_VERSION()`. It moved the row count to 0, and `begin_version` and the minimum valid version to the current version. It did not change the `partition_id` of the table.
- A `SELECT` with no `WHERE` did not build the statistics of a table created empty. A `SELECT` with a `WHERE` on the key built them: the count went from none to 0, with a time of refresh. A `TRUNCATE` did not move statistics that were not built.
- A disabled login and a login to a database that is `OFFLINE` both failed with `ELOGIN` that tedious did not mark as transient. The error log had one `Login failed` line for each attempt.

Run on 2026-11-25 against SQL Server 2022 (16.0.4325.4) in a container, through mssql 12.7.4 and tedious 20.3.3, while another session held an open `TRUNCATE` of one table:

- The queries of the statistics, the row counts and the last writes, each after `SET LOCK_TIMEOUT 2000`, failed with error 1222 after about 2 seconds. The query of the database version did not wait (13 ms).
- `request.query` of mssql runs a statement through `sp_executesql`, also with no parameters. `SET LOCK_TIMEOUT` in that statement did not stay on the connection after the statement failed with error 1222, or after a cancel at 500 ms: the next statement got `@@LOCK_TIMEOUT` -1.
- `request.batch` of mssql runs a batch as it is. A batch of `SET LOCK_TIMEOUT 2000`, the query and `SET LOCK_TIMEOUT -1` continued after error 1222 and reset the value. A cancel at 500 ms stopped the batch before the reset, so the connection kept `@@LOCK_TIMEOUT` 5000.

## Decisions

- [ADR 0001: A Change Tracking position carries the tracking generation](./docs/adr/0001-a-change-tracking-position-carries-the-tracking-generation.md)
- [ADR 0002: Each column is read as the text that SQL Server spells](./docs/adr/0002-each-column-is-read-as-the-text-that-sql-server-spells.md)
- [ADR 0003: An added field takes the next free name](./docs/adr/0003-an-added-field-takes-the-next-free-name.md)
- [ADR 0004: A copy ID carries the source identity](./docs/adr/0004-a-copy-id-carries-the-source-identity.md) (superseded in part by ADR 0009)
- [ADR 0005: A read with no rows for too long fails](./docs/adr/0005-a-read-with-no-rows-for-too-long-fails.md)
- [ADR 0006: The host limits discovery through its signal](./docs/adr/0006-the-host-limits-discovery-through-its-signal.md) (superseded in part by ADR 0003 of the SDK and by ADR 0048 of elt)
- [ADR 0007: A check that times out names what each read waited on](./docs/adr/0007-a-check-that-times-out-names-what-each-read-waited-on.md) (superseded in part by ADR 0003 of the SDK)
- [ADR 0008: A check whose query waits too long for a lock gives no news](./docs/adr/0008-a-check-whose-query-waits-too-long-for-a-lock-gives-no-news.md)
- [ADR 0009: The identity comes from the address, and discovery checks it against DB_NAME()](./docs/adr/0009-the-identity-comes-from-the-address-and-discovery-checks-it-against-db-name.md)
