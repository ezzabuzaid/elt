# Test helpers copied between packages

Many test files in this repo read a destination's SQLite file, and many write Core Data dates into a fixture. This note records where each helper is, which copies stay, and why.

A package exports no test support. So a test helper that several packages use stays copied in each package. Inside one package, the third place moves to that package's `src/testing/`. Until a package has three places, mirror every fix in each copy and name each file in the commit.

## SQLite row reader

The reader opens a SQLite file as read-only, runs one statement and returns its rows. The file closes when the reader returns. A row of `node:sqlite` has a null prototype, so a strict `deepEqual` with an object literal needs a copy of the row.

### Moved to `src/testing/`

These packages had three or more places. Each one now has `src/testing/stored-rows.ts` (`storedRows`), and the two files are the same.

- `packages/destinations/sqlite`: six places, in `index.test.ts` (four), `snapshot-memory.test.ts` and `sqlite-passes.test.ts`.
- `packages/sources/apple/calendar`: three places, in `calendar-source.test.ts`. One of them returned rows without a copy. Its callers read fields, so the copy does not change them.

`tsconfig.lib.json` of each package excludes `src/testing/**`, so `dist` holds no test code.

### Copied, one place in the package

| Package in `packages/sources` | Reader                           | Rows              |
| ----------------------------- | -------------------------------- | ----------------- |
| `apple/accounts`              | `rows(path, sql)`                | copies            |
| `apple/activity`              | `read(sql)` in the test's import | copies            |
| `apple/books`                 | `read(sql)` in the test's import | not copied        |
| `apple/call-history`          | `rows(path, sql)`                | copies            |
| `apple/clock`                 | `rows(directory, sql)`           | copies            |
| `apple/notification-center`   | `rows(path, sql)`                | copies            |
| `apple/safari`                | `read(sql)` in the test's import | not copied        |
| `apple/wallet`                | `rows(path, sql)`                | copies            |
| `arc/desktop`                 | `read(sql)`                      | copies            |
| `chromium/browser`            | `read(sql)` in the test's import | changed, see note |
| `dia/desktop`                 | `rows(path, sql)`                | copies            |
| `instagram/web`               | `rows(directory, sql)`           | copies            |
| `microsoft/teams`             | `rows(path, sql)`                | copies            |
| `slack/desktop`               | `rows(path, sql)`                | copies            |
| `web/pages`                   | `found(sql)` in `routes.test.ts` | copies            |
| `whatsapp/desktop`            | `rows(path, sql)`                | copies            |

Note: the Chromium reader also removes `loaded_at` and reads large integers as text, because a Chromium stream declares such a column as text.

### Copied, two places in the package

Each of these packages has one reader that returns rows without a copy and one that returns copies. A third place in one of them moves the reader to `src/testing/` (backlog #4048).

- `apple/contacts`: `read` and `rows` in `contacts.test.ts`.
- `apple/mail`: `read` and `rows` in `mail.test.ts`.
- `apple/messages`: `read` and `messagesRows` in `messages-source.test.ts`.
- `apple/notes`: `read` in `notes.test.ts` and `noteRows` in `notes-source.test.ts`.
- `apple/reminders`: `read` and `loaded` in `reminders-source.test.ts`.

### Not a copy

These do not count as the reader, because each does a different job.

- `packages/destinations/sqlite/src/index.test.ts`: the reader with `readBigInts` keeps integers that a number cannot hold.
- `packages/destinations/sqlite/src/view.test.ts`: `read` closes the folder to writes, because it tests a reader in a sandbox.
- A function that selects fixed columns and maps each row to its own shape. The map belongs to the test.

## Core Data reference date

`packages/codecs/apple-reference-date` reads a stored number as a date, and it exports the reference date as `referenceDateSeconds`, which SQL text can use. All production code reads the reference date from this codec. Its own test, `reference-date.test.ts`, keeps its literals. A test of other code uses the codec only when the test has another oracle. Otherwise the fixture and the code share one epoch, and a wrong epoch passes.

### Uses the codec

In these tests, `plutil` is the oracle, because it stores its own seconds.

- `packages/sources/apple/books`: `fromAppleSeconds`. The test gives a date to `plutil`. The sentinels `distantPast` and `distantFuture` stay literals in the test.
- `packages/sources/apple/safari`: `addFraction`. The test finds the seconds in the bytes that `plutil` wrote.

### Keeps the literal

In these tests, the code under test uses the codec, so the literal is the independent oracle.

- `packages/sdks/apple/knowledge/src/knowledge-store.test.ts`: the expected `startedAt`.
- `packages/sources/apple/accounts/src/accounts.test.ts`: `addedAt`.
- `packages/sources/apple/activity/src/activity.test.ts`: `appleEpoch` and `started`, because Biome's payload dates and the time of a record go through the codec.
- `packages/sources/apple/books/src/books.test.ts`: `appleSeconds`.
- `packages/sources/apple/call-history/src/call-history.test.ts`: `coreData`.
- `packages/sources/apple/contacts/src/contacts.test.ts`: `appleSeconds`.
- `packages/sources/apple/messages/src/messages-source.test.ts`: `appleNanoseconds`.
- `packages/sources/apple/notes/src/notes.test.ts` and `notes-source.test.ts`: `coreDataSeconds`.
- `packages/sources/apple/notification-center/src/notification-center.test.ts`: `appleTime`.
- `packages/sources/apple/safari/src/safari.test.ts`: `appleSeconds`.
- `packages/sources/apple/wallet/src/wallet.test.ts`: `appleTime` and the check of the stored expiration.
- `packages/sources/whatsapp/desktop/src/whatsapp-desktop.test.ts`: `coreData` and `statusSeconds`.

## Letter embedding model

`LetterModel` is a real `EmbeddingModelV4` of the AI SDK whose vector of a text counts each letter a to z, because a model server cannot run in a test. A test sets the answer for a text (`answers`), and a call that never answers until its signal aborts (`hangs`).

### Copied, one place in each package

| Package               | File                          | What differs                                                                                                                                                                  |
| --------------------- | ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `packages/embedding`  | `src/embedding.test.ts`       | The source: it also refuses calls (`refusing`), answers a status for a call (`answer`) and keeps each call (`calls`)                                                          |
| `packages/vectorizer` | `src/testing/letter-model.ts` | Only `answers`, `hangs` and `embedded`; `modelId` is `letters` when absent. The tests of each subpath import it (`sqlite.test.ts`, `postgresql.test.ts`, `sqlserver.test.ts`) |

The recipes of `packages/chunking` and `packages/destinations/sqlserver` have their own letter model, since a recipe is a full program that imports no test file.

## Vectorizer notes

`Notes` is a `Source` that gives one row with a stored file for each file of a folder. A vectorizer test with `loading: { file }` needs it, through a real `Pipeline`. `TextDocumentParser` of elt reads the files.

### Copied, two places in one package (strike 2)

| Package               | File                     | What differs                                                                            |
| --------------------- | ------------------------ | --------------------------------------------------------------------------------------- |
| `packages/vectorizer` | `src/sqlite.test.ts`     | The source                                                                              |
| `packages/vectorizer` | `src/postgresql.test.ts` | Nothing; the test that uses it builds its `PostgresDestination` pipeline inline (#5685) |

A third place in the package moves it into `src/testing/`. Until then, mirror each fix in both files and name both in the commit.

## Shifted clock

`shiftedClock()` gives the clock of one test's pipelines: the process's timers and high-resolution clock, and a wall clock that ticks with the process's and that `later(ms)` moves ahead, because revisits and blocks wait hours. The test hands it to its `Pipeline` as `clock`. The tests of a file run at the same time (the `@zukhruf/nx` test runner, zukhruf ADR 0026), so a test never replaces the process's `Date` with `t.mock.method(Date, 'now')` or `t.mock.timers`: every other test's pipeline reads that `Date` too, and two such mocks stack, so each test saw the sum of the others' shifts, and one restored out of order stayed for the rest of the file.

### Copied, three places in two packages (#6948)

| Package                         | File                     | What differs                                    |
| ------------------------------- | ------------------------ | ----------------------------------------------- |
| `packages/sources/web/pages`    | `src/web-source.test.ts` | The source                                      |
| `packages/sources/web/pages`    | `src/gone-pages.test.ts` | Nothing; `runs(origin, stream, clock)` takes it |
| `packages/sources/opensooq/web` | `src/listings.test.ts`   | Nothing                                         |

#6948 decides the one form, with the moved clock below. Until then, mirror each fix in the three files and name them in the commit.

## Moved clock

A clock with the process's timers and high-resolution clock, and a wall time that starts at a fixed date and moves only when the test moves it. A database test needs it: its reads and writes take real time, but the times that it compares must be known. Where a test runs more than one pass, move the time between them, or a time that a later pass writes by mistake is equal to the right one.

### Written by hand, past strike 3 (#6948)

| Package                              | Files in `src/`                                                                                                                                                   |
| ------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `packages/destinations/postgresql`   | `index.test.ts` (`movedClock()`), `as-of-reading.test.ts`, `retention.test.ts`                                                                                    |
| `packages/destinations/sqlite`       | `index.test.ts` (`movedClock()`), `as-of-reading.test.ts`, `as-of-definitions.test.ts`, `computed-as-of.test.ts`, `computed-dataset.test.ts`, `retention.test.ts` |
| `packages/destinations/sqlserver`    | `index.test.ts`                                                                                                                                                   |
| `packages/sources/woocommerce/store` | `products.test.ts`                                                                                                                                                |
| `packages/eca`                       | `eca.test.ts`                                                                                                                                                     |
| `packages/sdks/web/crawler`          | `revisit.test.ts`                                                                                                                                                 |

Write no new copy: #6948 decides the one form and moves each of these to it.

## Crawl clock

`clock(now)` gives a clock of `@sinonjs/fake-timers` whose timers wait whole milliseconds, for tests that move the time by the waits of an origin. Its `performance.now()` reads `hrtime()` of the fake clock, because the types of the package give `performance` as `any`.

### Moved to `src/testing/`

- `packages/sources/web/pages`: `src/testing/crawl-clock.ts`, from three places (`link-discovery.test.ts`, `origins.test.ts` and `web-source.test.ts`).

### Copied, two places in the package

- `packages/sdks/web/crawler`: `origins.test.ts` and `slowdown.test.ts`. A third place moves it to `src/testing/`.

Mirror every fix in the three files and name them in the commit.

## JSON object reader

`jsonObject(text)` parses a text and gives the fields of its object as `unknown`, and fails when the text holds no object. A test reads a field without a claim about its type.

| Package                             | File                           | What differs                                                     |
| ----------------------------------- | ------------------------------ | ---------------------------------------------------------------- |
| `packages/destinations/sqlite`      | `src/testing/json-rows.ts`     | The source. It also has `jsonRows(text)` for an array of objects |
| `packages/sources/apple/mail`       | `src/mail.test.ts`             | Takes `unknown`                                                  |
| `packages/sources/apple/messages`   | `src/messages-source.test.ts`  | Takes `unknown`                                                  |
| `packages/sources/whatsapp/desktop` | `src/whatsapp-desktop.test.ts` | Takes `unknown`                                                  |

A package exports no test support, so the copies stay. Mirror every fix in each copy and name each file in the commit.

## App bundle of a Node clone

`app(folder)` writes an app bundle whose main executable is a clone of the test's Node binary. LaunchServices opens it as its own client, so macOS decides a privacy grant for that app and not for the terminal. A copy of an Apple binary such as `/bin/sleep` does not run outside its path (launch constraints, macOS 13), so the clone is of Node.

### Copied, two places in two repositories (strike 2)

| Repository | File                                                              | What differs                                                                                                                                                       |
| ---------- | ----------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| zukhruf    | `packages/macos/tcc/src/client.test.ts`                           | The source. Bundle `com.zukhruf.tcc.probe`, named Probe; it returns nothing, since its tests read the pid that the app writes (zukhruf aeeea18e)                   |
| elt        | `packages/sdks/apple/eventkit/src/eventkit-access.prompt.spec.ts` | Bundle `com.eltjs.eventkit.prompt`, named EventKit Prompt; it signs the bundle ad hoc, since macOS records a grant against the code signature, and returns nothing |

A package exports no test support. A third place decides where the helper goes. Until then, mirror each fix in both files and name both in the commit.

## EventKit access check

`readable(entity)` runs the eventkit helper's own read of the collections. It answers whether the test process may read Calendar or Reminders. The helper only reads and never asks, while a store's read asks macOS when access is not decided and then waits for an answer, which no one at CI's runner gives. A live test calls it first and skips without access.

### Copied, two places in two packages (strike 2)

| Package                            | File                           | What differs |
| ---------------------------------- | ------------------------------ | ------------ |
| `packages/sources/apple/calendar`  | `src/calendar-source.test.ts`  | Nothing      |
| `packages/sources/apple/reminders` | `src/reminders-source.test.ts` | Nothing      |

A third place decides where it goes. Until then, mirror each fix in both files and name both in the commit.

## Snapshot map state reader

A source's extract reads the keys of the snapshot that it resumes from in the map state `snapshot` of its `PartitionStates` (elt ADR 0038), so a test can tell a resumed partition from a new one: `Array.fromAsync(states.state('snapshot', format).entries())`, with a format whose values the test does not read.

| Package                            | Place                                                                        | Gives                       |
| ---------------------------------- | ---------------------------------------------------------------------------- | --------------------------- |
| `packages/destinations/sqlite`     | `index.test.ts` (`Sites` of the partition tests), `relocated-import.test.ts` | the keys; the count of keys |
| `packages/destinations/postgresql` | `relocated-warehouse.test.ts`                                                | the count of keys           |

elt-sqlite has two places: its third moves to `src/testing/`. Until then, mirror every fix in both and name both files in the commit.

## EventKit scratch-store lock

The live tests on this Mac share one event calendar and one reminders list. A test holds them alone, in every process, through an exclusive transaction (`BEGIN EXCLUSIVE`) on `~/Library/Caches/elt/eventkit-tests.sqlite`. A process that dies releases the transaction. The tests of one file run at the same time, and the wait of `node:sqlite` for the transaction is synchronous: a second test of the same process would block the event loop while the first test holds the transaction, so the first test could never finish. So the tests of one process first take turns on a static `Lock` of `@zukhruf/async`, and only the holder of the turn opens the transaction. One `DisposableStack` holds the turn and the transaction, and releases both when the test disposes the scratch object or when the open fails.

### Copied, three places in three packages

| Package                            | Class and file                                     | What differs                                                                                                                                            |
| ---------------------------------- | -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `packages/sources/apple/calendar`  | `ScratchCalendar` in `src/calendar-source.test.ts` | Holds the event calendar and gives its id and title. Gives null when no account accepts a new calendar                                                  |
| `packages/sdks/apple/eventkit`     | `ScratchEventKit` in `src/eventkit-stores.test.ts` | Holds the calendar or the list that the test names (`events()` or `reminders()`) and writes the test's items into it. Has no case for a missing account |
| `packages/sources/apple/reminders` | `ScratchList` in `src/reminders-source.test.ts`    | Holds the reminders list and gives its id. Gives null when no account accepts a new list                                                                |

The three use the same transaction file, so a test of one package also waits for the tests of the other two.

A test that reads every calendar or every list, and not only the scratch one, also holds the scratch object for the read, so that no other test writes meanwhile. A test that finds its own helper with `pgrep` runs the helper through a symlink in its own temporary folder, so that it does not find the helper of another test of the same process.

A package exports no test support, so the three copies stay. Mirror every fix in each copy and name each file in the commit.

## Postgres databases with the warehouse applied

Each test database is a clone of a `@zukhruf/testing` template where the warehouse declaration of `@eltjs/elt-postgresql` is applied, as a host applies it before a pass. The template's key is the declaration's statements.

| Package                                                                                                                                    | Place                                                                      | What changed                      |
| ------------------------------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------- | --------------------------------- |
| `packages/destinations/postgresql`                                                                                                         | `src/testing/warehouse-databases.ts` (`warehouseDatabases`), 19 test files | The source.                       |
| `packages/sources/google/health`, `packages/sources/google/search-console`, `packages/sources/microsoft/sql-server`, `packages/vectorizer` | the `Postgres` template in the one test file                               | Inline: one place in the package. |

## The warehouse declaration that the host applies

A SQLite or SQL Server destination makes none of its fixed tables and views, such as the tables of the numbering and of the sync history. A load only checks them, and throws `SchemaDriftError` when one is missing or stale. So each test that loads applies `warehouse` of the destination first, with `rows: 'keep'`, as a host does before the first load.

### SQLite: `withWarehouse(destination)`

It opens the file of the destination with `open` of `@zukhruf/sqlite-open`, applies `warehouse` and gives the destination back. The copy in `packages/destinations/sqlite` gives the package's `busyTimeout`; the other copies give no timeout. A test that deletes the file and loads again calls it again, as a host applies to a new file.

| Package                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        | Place                                                                 |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| `packages/destinations/sqlite`, `packages/sources/web/pages`                                                                                                                                                                                                                                                                                                                                                                                                                                                   | `src/testing/warehouse.ts`, in each of the two                        |
| `packages/sources/apple/notes`, `packages/sources/microsoft/sharepoint`, `packages/sources/opensooq/web`                                                                                                                                                                                                                                                                                                                                                                                                       | copied in each of the two test files (strike 2)                       |
| `packages/sources/web/opentelemetry`                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | copied in each of the four test files that load (agent-backlog #7146) |
| `packages/opentelemetry`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       | inline: `connection` of each of the two test files, and one test      |
| `packages/chunking`, `packages/eca`, `packages/embedding`, `packages/vectorizer`, `packages/sources/apple/accounts`, `apple/activity`, `apple/books`, `apple/calendar`, `apple/call-history`, `apple/clock`, `apple/contacts`, `apple/mail`, `apple/messages`, `apple/notification-center`, `apple/reminders`, `apple/safari`, `apple/wallet`, `packages/sources/arc/desktop`, `chromium/browser`, `dia/desktop`, `instagram/web`, `microsoft/teams`, `slack/desktop`, `whatsapp/desktop`, `woocommerce/store` | the one test file that loads                                          |

A test that loads in a child process applies in the child's own code, after it makes the destination (19 places: the import-as-a-host tests of the Apple, Chromium, SharePoint and WhatsApp sources, and the child processes of `packages/destinations/sqlite` and `web/pages`).

### SQL Server: the database of a test

Each test file of `packages/destinations/sqlserver`, and `packages/vectorizer/src/sqlserver.test.ts`, applies `warehouse`, the declaration of every fixed object of the warehouse (elt-sqlserver ADR 0020), on a `SqlServerDataSource` of its own, in the function that makes the test's database, after it turns on row versions. `@zukhruf/testing` has no SQL Server template, so each database applies it on its own. `index.test.ts` names it `applyWarehouse(login)`, because two tests apply only after a load that the missing or stale tables refused, and `index.test.ts` and `pass-status.test.ts` take `applied: false` for a database where the host applied nothing. A database that keeps no row versions gets no warehouse in `index.test.ts` unless a test asks for it: its tests show that the first load refuses it before it makes anything, and a test that records the pass applies it, since the sync history's tables are in it.

## Held step

`heldStep()` gives a step of a read that waits until the test releases it, and a promise that settles once the read reached it.

- `src/testing/held-step.ts` of `packages/destinations/sqlite`, `packages/destinations/postgresql` and `packages/destinations/sqlserver`, each from three or more places of its package. The three files are the same but for a comment.

## Held transaction of SQL Server

`holding(dataSource, text)` runs a text in a transaction and holds the transaction open until its disposal, which commits it.

- `packages/destinations/sqlserver`: `src/testing/holding.ts`, from three places.
- Copied, one place in the package: `packages/sources/microsoft/sql-server/src/sql-server-source.test.ts` and `packages/sdks/microsoft/sql-server/src/sql-server-database.test.ts`. The copy of the SDK uses a typed `Promise.withResolvers()`, because the package has no `@zukhruf/async`.

## Small copies, one place in each package

- The order of rows by their JSON text, for a comparison that regards no order: `sorted` in two files of `packages/sources/web/opentelemetry`, `byText` in `derived-during-pass.test.ts` of `packages/destinations/sqlite` and in `sqlite-source.test.ts` of `packages/sources/sqlite/database`.
- `readable(destination, position?)`, whether a destination still reads as of a position: `as-of-reading.test.ts` of `packages/destinations/postgresql` and `reading.test.ts` of `packages/destinations/sqlserver`.
- `pollDue`, the wait for the next poll of a watch: the tests of `packages/sources/apple/contacts`, `apple/messages` and `packages/sources/slack/desktop`.
- `promisify(execFile)` typed with `CustomPromisifyLegacy`: about nine test files, one in each package. `Command` of `@zukhruf/process` takes its place (#8581).
