# A database file storage holds one connection and stores a file of one chunk in one insert

Updated 2026-12-11 (54c74a9e, #7826): the reason of decision 3 no longer holds. `SqlServerFiles` now runs on a `SqlServerDataSource` of `@zukhruf/sql`, an mssql pool that sets no 30-second limit on a wait for a connection. The storage still sends its statements one at a time through its `Lock`, so 200 saves at once hold one connection of the pool, not one connection for each save up to the size of the pool. From 2026-12-10 (66fb753a, #7707) to then, a `SqlServerConnection` held one tedious connection, not an mssql pool.

Status: Accepted 2026-12-08 (backlog #7648).

Decision-makers: Ezz approved the design of #7648: one connection for the life of the storage, one check of its table, and one insert for a file of one chunk. The session that built #7648 chose the SQL of each engine and the serial statements on SQL Server from the evidence below.

`DatabaseFiles` (ADR 0030 and elt-sqlserver ADR 0015) opened a connection for each call: each `save`, `retain`, `open` and `head` connected, checked the warehouse declaration with `@zukhruf/schema-drift`, ran its statements and closed. A save wrote its chunks under a pending name, renamed them to the name of the content, and removed the pending name: three statements for each file, also for a file of one chunk. On 2026-12-08 a first load of the 5,929 WhatsApp attachments into the Postgres warehouse (RTT 24 ms) stored 0.87 files a second: `pg_stat_database.sessions` rose 0.87 a second while the import sat at 0 to 16% CPU, so the load needed about 1.9 hours. The round-trip report (`elt-pass-round-trips.md`, pass c) counted 11 waits and a TCP connect for each stored file: 3 for the handshake, 2 for the check, 2 for the unprepared `INSERT`, 2 for the rename and 2 for the `DELETE`.

The storage keeps its own connection, not the connection of a load, for a reason that stays true: files and rows do not share a transaction, so a save is durable when it resolves, before the rows that name it commit. A dedicated connection that the storage keeps for its life keeps that reason.

## Decision

1. **`FileStorage` is `AsyncDisposable`.** It has an abstract `[Symbol.asyncDispose]()`. Whoever makes a storage disposes it after its last call: `await using files = destination.files()`. `LocalFiles` holds nothing, and its dispose does nothing.
2. **A `DatabaseFiles` holds one connection from its first call to its dispose.** The first call connects, and the subclass's `connect()` checks the table, so the storage checks it once. The calls that run at the same time share the connection: postgres.js pipelines them on its one session (`max: 1`), and SQLite's `DatabaseSync` runs each statement at once. A connect that fails is not kept, so the next call connects again. The dispose waits for the calls that run, then closes the connection.
3. **SQL Server sends the statements of the storage one at a time.** A `SqlServerConnection` is an mssql pool of one connection. A statement that comes while another runs waits in the queue of the pool (tarn), which fails it after 30 seconds (`acquireTimeoutMillis`, tarn 3.1.2 `dist/Pool.js:72`; elt-sqlserver passes no value). `SqlServerFiles` puts its statements through a `Lock` of `@zukhruf/async`, whose line has no time limit.
4. **A file of one chunk is one insert-if-absent.** A content that gives one chunk of at most 4 MiB, as an empty file does, has the name of its bytes before the write. `DatabaseFiles.save` reads the first chunk and then asks for a second. When there is none, the new abstract `insert` writes chunk 0 under its final name in one statement that does nothing when the scope has the file:
   - Postgres: `INSERT … ON CONFLICT ("scope", "name", "n") DO NOTHING`, on the primary key of `_warehouse._elt_files`.
   - SQLite: `INSERT … ON CONFLICT ("scope", "name", "n") DO NOTHING`, on the primary key of `_elt_files`.
   - SQL Server: `INSERT … SELECT … WHERE NOT EXISTS (SELECT 1 FROM … WITH (UPDLOCK, HOLDLOCK) WHERE … AND [n] = 0)`. The hints hold the key range that the check read until the insert ends, so a save of the same file on another session waits, then finds the file.
5. **A longer file keeps the pending name.** Its chunks go under `.pending-<uuid>`, one `UPDATE` renames them when the scope has no file of that name, and the pending chunks then go. Thus no reader ever sees a part of a file of more than one chunk. The save holds at most two chunks in memory, one more than before: the first, and the one it reads.
6. **Postgres prepares each statement of the storage.** Each statement of `PostgresFiles` is of fixed text and runs with `fixedText` (`prepare: true`), so its later runs on the session need no Describe.

Refs do not change: `<scope hash>/<sha256 of bytes><extension>`.

## Considered Options

- **A connection for each call, as before.** It costs a TCP connect, a handshake and a check for each file: 0.87 files a second on a link of 24 ms.
- **The connection of the load.** A file would then commit with the rows that name it, and a save would not be durable when it resolves. The reason for the storage's own connection (the second paragraph above) rules it out.
- **A connection for each pass, which the pipeline gives to the storage.** `FileStorage` has no pass, and a host makes a storage once, when it declares its tables (`.store(destination.files())`). The pipeline would need a new call into every storage for a need of the database kind only.
- **The pending name for each file, as before.** The pending name hides a file of many chunks until all of them are written. One statement writes a file of one chunk at once, so the pending name, the rename and the remove only cost two more statements.
- **SQLite `INSERT OR IGNORE`.** It also ignores a `NOT NULL` or `CHECK` failure. `ON CONFLICT` on the key ignores only the file that the scope holds.
- **SQL Server `MERGE`.** A `MERGE` needs the same `HOLDLOCK` to be safe from two sessions, and it is a longer statement for one insert.
- **Several small files in one statement (#7643).** One insert for each file already takes one wait on a prepared statement. This stays open.

## Consequences

- Every caller of `destination.files()` disposes the storage. A storage that nobody disposes keeps its connection: a Postgres or SQL Server session stays open, and a test database cannot be dropped. Context Compiler's connector (`packages/connectors/connector/src/connector.ts`) changes with this decision.
- A save of a file of one chunk is one statement and one wait on a warm session, instead of 11 waits and a TCP connect.
- One connection carries every call of a storage. Many large files at the same time now share one TCP stream on Postgres, and one statement at a time on SQL Server. This was not measured.
- A Postgres session that ends is made again by postgres.js at the next statement. A `SqlServerConnection` never connects again (its own comment), so after the server ends its session each later call of the storage fails until the storage is disposed and made again.

## Confirmation

The tests are black-box, against real engines (Postgres 18 and SQLite on the Mac; SQL Server 2025 on devbox's amd64 engine).

- `packages/destinations/postgresql/src/postgres-files.test.ts`:
  - "a storage stores many files over one session of its own, which its dispose closes: 200 saves at once open one session, and each file reads back". Red on the old behaviour: `sessions: 0` (no session outlived its call). Green: one `elt-files` backend in `pg_stat_activity` while the storage lives, none after its dispose.
  - "a save of a file of one chunk writes one row under the name of its bytes …". Red on the old behaviour: `n_tup_ins 4, n_tup_upd 3, n_tup_del 1` in `pg_stat_user_tables` for three new files and one file that the scope held. Green: `3, 0, 0`.
  - "a save of bytes the scope holds gives the ref of the stored file and stores no second copy, for a file of one chunk and of three". Green before and after; it guards the new insert.
- `packages/destinations/sqlite/src/sqlite-files.test.ts`: the same save of bytes that the scope holds; "a storage whose first save failed on a file where the host applied nothing connects again at its next save …"; "a dispose while a save of three chunks runs waits for the save …".
- `packages/destinations/sqlserver/src/sql-server-files.test.ts`: one session in `sys.dm_exec_sessions` for 200 saves at once, and the save of bytes that the scope holds. They skip on an aarch64 engine, which emulates SQL Server; on devbox's amd64 engine (`DOCKER_CONTEXT=devbox`) the file's 8 tests passed on 2026-12-08. Recovery after the server ends the session is #7665.
- Mutations, in memory with `mutate.mjs` of coding:write-test: no `ON CONFLICT` in SQLite or Postgres, CAUGHT; no reset after a failed connect, CAUGHT; a dispose that does not wait, CAUGHT ("database is not open"); a file of one chunk sent down the pending path, CAUGHT (`n_tup_upd` 3); a connect for each call failed the session test with "sorry, too many clients already" (TIMEOUT: the leaked sessions held the process open).
- The measurement: backlog #7648, 2026-12-08 13:53 to 14:10, MacBook to the devbox warehouse; the report `elt-pass-round-trips.md` (pass c, "files"). A re-measure of the WhatsApp first load stays open.
