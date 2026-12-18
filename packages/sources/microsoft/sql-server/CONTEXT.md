# SQL Server

A host wants the tables of a SQL Server database in its warehouse, with a read-only login and nothing enabled on the server. The SQL Server source discovers one stream for each table that the login can read, and reads each table with the best sync strategy that the table and the login allow. The words that all of elt uses, for example stream, copy, checkpoint and reset, are in the glossary of [elt](../../../elt/CONTEXT.md).

## Language

**Discovery**:
The step that lists the readable user tables of one database and makes a stream for each of them, with its fields and its sync strategy, `discover({ signal })`. The pipeline asks for it at the start of each run and each watch, so a changed table arrives as a changed stream.
_Avoid_: Scan, introspection, catalog read

**Sync strategy**:
How a stream reads its table: Change Tracking, rowversion, snapshot or full refresh. Discovery selects the first strategy that the table and the login allow.
_Avoid_: Sync mode (a sync mode is elt's `incremental` or `full_refresh`), method, cursor

**Gauge**:
A value that a watch reads on each check, such as the statistics of one table or the Change Tracking version of the database. Each sync strategy names the gauges of its stream. A check wakes a stream when one of its gauges changed.
_Avoid_: Change signal, probe, trigger, counter (a counter is one kind of value)

**Phase**:
What a read of a check waits on: `open` (the login of the session of the watch) or one query, `statistics`, `rowCounts`, `lastWrites` or `version`. A read that still waits when the check times out fails with an error that names its phase.
_Avoid_: Step, stage

**No news**:
What the query of a collector gives when it waits longer than 2 seconds for a lock: the values that its last read gave, so its gauges are unchanged. The next check reads the query again.
_Avoid_: Skip, stale value, cache

**Position**:
Where a Change Tracking stream is in the change history of its table: a Change Tracking version and the tracking generation of the table.
_Avoid_: Cursor, offset, watermark, version (the version is one part of the position)

**Tracking generation**:
The table's `begin_version` and the creation time of its change table. A `TRUNCATE` or enabling tracking again starts a new generation.
_Avoid_: Epoch, history version

**Change history**:
What Change Tracking keeps of the changes of a table, from its minimum valid version to the database's current version.
_Avoid_: Change log, CDC (CDC is a different SQL Server feature, which the source does not read), journal

**Source identity**:
`sql-server:<database>`. It names the database, not the server. It is the first part of each copy ID.
_Avoid_: Connection name, server, location
