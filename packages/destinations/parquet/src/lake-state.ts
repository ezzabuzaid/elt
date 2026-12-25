import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import type { DatabaseSync } from 'node:sqlite';

import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { WriteAheadLog, open } from '@zukhruf/sqlite-open';

import type { Clearing, PipelineClock } from '@eltjs/elt';
import { StoredRowsRefusedError } from '@eltjs/elt';

import type { ColumnTypes } from './column-types.ts';
import type { DraftFile } from './drafts-folder.ts';
import { FileLog, type PendingFile, type Removal } from './file-log.ts';
import type { LakeFolder } from './lake-folder.ts';
import type { ParquetTable } from './parquet-table.ts';
import { StoredTable } from './stored-table.ts';
import { fileNumber, numberedFile, overwrittenFile } from './table-files.ts';

// How long a connection waits for the commit of another connection, in
// milliseconds.
const busyTimeout = 30_000;

// By the location of a table: the copy that committed to it (Owner), which a
// clear forgets; the number of its last file, which a clear keeps, so no
// number is used twice; and the type of every column that a file of the table
// ever had (columnTypes), so a column that comes back keeps its type. The
// checkpoint store makes its own tables beside these.
const tables = {
  name: '@eltjs/elt-parquet/tables',
  statements: [
    `CREATE TABLE "_elt_writers" ("target" TEXT PRIMARY KEY, "folder" TEXT NOT NULL, "writer" TEXT NOT NULL, "has_files" INTEGER NOT NULL) STRICT`,
    `CREATE TABLE "_elt_numbers" ("target" TEXT PRIMARY KEY, "last" INTEGER NOT NULL) STRICT`,
    `CREATE TABLE "_elt_columns" ("target" TEXT NOT NULL, "column" TEXT NOT NULL, "storage" TEXT NOT NULL, "spelling" TEXT NOT NULL, PRIMARY KEY ("target", "column")) STRICT`,
    // The two tables of FileLog.
    `CREATE TABLE "_elt_pending" ("draft" TEXT PRIMARY KEY, "load" TEXT NOT NULL, "target" TEXT NOT NULL, "folder" TEXT NOT NULL, "file" TEXT NOT NULL) STRICT`,
    `CREATE TABLE "_elt_removals" ("id" INTEGER PRIMARY KEY AUTOINCREMENT, "target" TEXT NOT NULL, "folder" TEXT NOT NULL, "file" TEXT NOT NULL) STRICT`,
  ],
};

// What one copy writes into a table: who writes it, the stream that it loads,
// and the type of each column (columnTypes).
export type TableWrite = {
  readonly table: ParquetTable;
  readonly writer: string;
  readonly stream: string;
  readonly types: ColumnTypes;
};

// A connection to the state file of a lake folder. A commit records what it
// does to the files in one transaction, and then changes them (ADR 0002).
export class LakeState implements Disposable {
  readonly database: SqliteDatabase;
  readonly #lake: LakeFolder;
  readonly #log: FileLog;
  readonly #tables: LakeTables;

  constructor(lake: LakeFolder) {
    mkdirSync(dirname(lake.state), { recursive: true });
    this.#lake = lake;
    // The log must be on the disk before the change that it describes. With
    // the default, NORMAL, a power loss can take back a commit
    // (https://sqlite.org/pragma.html#pragma_synchronous).
    const connection = open(lake.state, {
      timeout: busyTimeout,
      journal: new WriteAheadLog({ synchronous: 'full' }),
    });
    this.database = new SqliteDatabase(connection);
    this.#log = new FileLog(connection, lake);
    this.#tables = new LakeTables(connection, lake);
    try {
      this.database.provision(tables, { rows: 'keep' });
    } catch (error) {
      connection.close();
      throw error;
    }
  }

  // Removes the drafts folders of the loads that ended and that no table waits
  // for. A load that ends meanwhile is not among ended, so its folder stays
  // for the next load.
  async sweep(clock: PipelineClock): Promise<void> {
    const { loads } = this.#lake;
    const ended = loads.ended();
    const awaited = new Set(this.#log.pending().map(({ load }) => load));
    await loads.remove(
      ended.filter((load) => !awaited.has(load)),
      clock,
    );
  }

  // Finishes what ended loads left of a table: the drafts that wait for their
  // rename, and then the files to remove. A load that still runs finishes its
  // own.
  async finish(
    { location }: ParquetTable,
    clock: PipelineClock,
  ): Promise<void> {
    const { pending, removals } = this.database.transaction(() => {
      const pending = this.#log
        .pending(location)
        .filter(({ load }) => !this.#lake.loads.runs(load));
      for (const file of pending) this.#lake.place(file);
      return { pending, removals: this.#log.remove(location) };
    });
    if (pending.length === 0 && removals.length === 0) return;
    await this.#settle(pending, removals);
    this.database.transaction(() => {
      for (const file of pending) this.#log.forgetPending(file);
    });
    await this.sweep(clock);
  }

  // Puts the renames and the removals of files on the disk, and only then
  // forgets the removals.
  async #settle(
    placed: readonly PendingFile[],
    removals: readonly Removal[],
  ): Promise<void> {
    const folders = [...placed, ...removals].map(({ folder }) => folder);
    for (const folder of new Set(folders)) await this.#lake.sync(folder);
    if (removals.length === 0) return;
    this.database.transaction(() => {
      for (const removal of removals) this.#log.forgetRemoval(removal);
    });
  }

  // Refuses an overwrite that cannot commit.
  overwriting({ table, writer }: TableWrite): void {
    this.database.transaction(() => {
      this.#tables.stored(table).refuse(writer);
    });
  }

  // Refuses an append that cannot commit, and gives the table that it adds to.
  // A fresh table forgets the files that a person removed, so the copy starts
  // over once, also when it then has no rows.
  appending(write: TableWrite): Pick<StoredTable, 'fresh'> {
    return this.database.transaction(() => {
      const stored = this.#appendable(write);
      if (stored.fresh) this.#tables.disown(write.table);
      return stored;
    });
  }

  // Records, in the open transaction, that a draft replaces every file of a
  // table.
  overwrite(write: TableWrite, draft: DraftFile): void {
    const stored = this.#tables.stored(write.table);
    stored.refuse(write.writer);
    this.#tables.discard(
      write.table,
      stored,
      stored.files.filter((file) => file !== overwrittenFile),
    );
    this.#record(write, stored, { ...draft, file: overwrittenFile });
  }

  // Records, in the open transaction, that a draft becomes the next file of a
  // table.
  append(write: TableWrite, draft: DraftFile): void {
    const stored = this.#appendable(write);
    // This commit would save a checkpoint past rows that are gone. Without it,
    // the next load finds a fresh table and starts over.
    if (stored.removed)
      throw new Error(
        `The files of table ${write.table.name} were removed while the copy loaded; the next run loads the table again`,
      );
    if (!stored.holdsRows) this.#tables.discard(write.table, stored, []);
    // The files that this load renamed before are on the disk.
    for (const file of this.#log.pending(write.table.location))
      if (file.load === draft.load && !this.#lake.loads.holds(file))
        this.#log.forgetPending(file);
    this.#record(write, stored, {
      ...draft,
      file: numberedFile(stored.last + 1),
    });
  }

  // Records, in the open transaction, that a copy had no rows to append. When
  // a person removed the files since the copy prepared, the table still has to
  // have files, so the next load starts over.
  appendNothing(write: TableWrite): void {
    const stored = this.#appendable(write);
    this.#own(write, stored, { hasFiles: stored.hadFiles });
  }

  // Renames a draft whose commit is saved into its table, and removes the
  // files that it replaces. A clear or an overwrite that came between forgot
  // the draft, and its rows are then no longer part of the table.
  async place({ draft }: DraftFile): Promise<void> {
    const { placed, removals } = this.database.transaction(() => {
      const placed = this.#log.pending().filter((file) => file.draft === draft);
      for (const file of placed) this.#lake.place(file);
      return {
        placed,
        removals: placed.flatMap(({ target }) => this.#log.remove(target)),
      };
    });
    await this.#settle(placed, removals);
  }

  // Removes every file of a table, which leaves it with no owner. The
  // transaction of the reset, on the connection that it gives, decides it
  // with the checkpoint of the copy (elt ADR 0054), so a crash after it
  // leaves no part of the table: the next load of the table removes the rest.
  async empty(
    table: ParquetTable,
    writer: string,
    reset: Clearing<'sqlite'>['reset'],
  ): Promise<void> {
    await reset(({ connection }) => {
      const tables = new LakeTables(connection, this.#lake);
      const stored = tables.stored(table);
      stored.refuse(writer);
      tables.discard(table, stored, stored.files);
      tables.disown(table);
      return undefined;
    });
    const removals = this.database.transaction(() =>
      this.#log.remove(table.location),
    );
    await this.#settle([], removals);
  }

  [Symbol.dispose](): void {
    this.database.connection.close();
  }

  // The table that an append adds to: of the writer, and with no column of
  // another type. The types of a table that holds no rows bind nobody.
  #appendable({ table, writer, stream, types }: TableWrite): StoredTable {
    const stored = this.#tables.stored(table);
    stored.refuse(writer);
    if (!stored.holdsRows) return stored;
    for (const { column, storage, spelling } of this.database.connection
      .prepare(
        'SELECT "column", "storage", "spelling" FROM "_elt_columns" WHERE "target" = ?',
      )
      .all(table.location)) {
      const next = types.get(String(column));
      if (next !== undefined && next.storage !== storage)
        throw new StoredRowsRefusedError(
          table.name,
          stream,
          'type',
          new TypeError(
            `column ${next.name} is ${String(spelling)} in the table, and is ${next.spelling} in the stream`,
          ),
        );
    }
    return stored;
  }

  #own(
    { table, writer }: TableWrite,
    { folder }: StoredTable,
    { hasFiles }: { hasFiles: boolean },
  ): void {
    this.database.connection
      .prepare(
        'INSERT INTO "_elt_writers" ("target", "folder", "writer", "has_files") VALUES (?, ?, ?, ?) ON CONFLICT ("target") DO UPDATE SET "folder" = excluded."folder", "writer" = excluded."writer", "has_files" = excluded."has_files"',
      )
      .run(table.location, folder, writer, Number(hasFiles));
  }

  // Records the writer of a table, its columns, and the file that a draft
  // becomes.
  #record(
    write: TableWrite,
    stored: StoredTable,
    { load, draft, file }: DraftFile & { readonly file: string },
  ): void {
    const { connection } = this.database;
    const { location: target } = write.table;
    this.#own(write, stored, { hasFiles: true });
    connection
      .prepare(
        'INSERT INTO "_elt_numbers" ("target", "last") VALUES (?, ?) ON CONFLICT ("target") DO UPDATE SET "last" = excluded."last"',
      )
      .run(target, Math.max(stored.last, fileNumber(file) ?? 0));
    const column = connection.prepare(
      'INSERT INTO "_elt_columns" ("target", "column", "storage", "spelling") VALUES (?, ?, ?, ?) ON CONFLICT ("target", "column") DO NOTHING',
    );
    for (const [key, { storage, spelling }] of write.types)
      column.run(target, key, storage, spelling);
    this.#log.addPending({ target, folder: stored.folder, file, load, draft });
  }
}

// What the state says of the tables of a lake folder, and what empties one,
// in the transaction that is open on a connection.
class LakeTables {
  readonly #connection: DatabaseSync;
  readonly #lake: LakeFolder;
  readonly #log: FileLog;

  constructor(connection: DatabaseSync, lake: LakeFolder) {
    this.#connection = connection;
    this.#lake = lake;
    this.#log = new FileLog(connection, lake);
  }

  // The table as it is now. Its removals happen first, so that no file which
  // is to go counts as one of the table. The log keeps them until their
  // folder is synced, which an open transaction cannot wait for.
  stored(table: ParquetTable): StoredTable {
    this.#log.remove(table.location);
    const connection = this.#connection;
    const owner = connection
      .prepare(
        'SELECT "folder", "writer", "has_files" FROM "_elt_writers" WHERE "target" = ?',
      )
      .get(table.location);
    const number = connection
      .prepare('SELECT "last" FROM "_elt_numbers" WHERE "target" = ?')
      .get(table.location);
    return new StoredTable(this.#lake, this.#log, table, {
      owner: owner && {
        folder: String(owner.folder),
        writer: String(owner.writer),
        hasFiles: owner.has_files === 1,
      },
      last: Number(number?.last ?? 0),
    });
  }

  // Forgets what a table held: its columns, the drafts that wait for it, and
  // files, which are to be removed.
  discard(
    { location }: ParquetTable,
    { folder }: StoredTable,
    files: readonly string[],
  ): void {
    this.#connection
      .prepare('DELETE FROM "_elt_columns" WHERE "target" = ?')
      .run(location);
    for (const file of this.#log.pending(location))
      this.#log.forgetPending(file);
    for (const file of files)
      this.#log.addRemoval({ target: location, folder, file });
  }

  disown({ location }: ParquetTable): void {
    this.#connection
      .prepare('DELETE FROM "_elt_writers" WHERE "target" = ?')
      .run(location);
  }
}
