import { hash, randomUUID } from 'node:crypto';
import type { DatabaseSync, SQLInputValue } from 'node:sqlite';

import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import {
  SQLITE_CONSTRAINT,
  SQLITE_CONSTRAINT_CHECK,
  SQLITE_CONSTRAINT_DATATYPE,
  SQLITE_MISMATCH,
  open,
  sqliteResultCode,
} from '@zukhruf/sqlite-open';
import { transaction } from '@zukhruf/sqlite-transaction';

import type {
  Clearing,
  CopyConfiguration,
  DeleteOperation,
  FieldValues,
  Partition,
  ReloadMode,
  Reloads,
  Stage,
  StoredFit,
  TargetDescription,
} from '@eltjs/elt';
import {
  SomePartitions,
  StoredRowsRefusedError,
  TargetOwnedError,
  Writer,
  afterRefusal,
  changedShapes,
  describeTarget,
  keptColumns,
  readPartitions,
  reloadMode,
  storedFileFields,
  wholeStream,
} from '@eltjs/elt';

import { busyTimeout } from './busy-timeout.ts';
import type { SQLiteColumn } from './sqlite-column.ts';
import { recordCopy } from './sqlite-copies.ts';
import { describe, describedTypes } from './sqlite-descriptions.ts';
import type { SQLiteDestination } from './sqlite-destination.ts';
import { SQLiteHistory, rowHash } from './sqlite-history.ts';
import { identifiers } from './sqlite-identifiers.ts';
import { SQLiteLoad, expire } from './sqlite-loads.ts';
import { SQLiteReaderView } from './sqlite-reader-view.ts';
import { SQLiteShapes } from './sqlite-shapes.ts';
import type { SQLiteTable, StoredColumn } from './sqlite-table.ts';
import {
  derivedStatus,
  reloadsTable,
  warehouse,
  writersTable,
} from './sqlite-warehouse.ts';

// The extended codes of a value a column's kind refuses: a STRICT column's
// type, or the CHECK that keeps a boolean, date or time canonical, the only
// CHECKs of the table that the rebuild makes.
const typeRefusals: ReadonlySet<number> = new Set([
  SQLITE_CONSTRAINT_DATATYPE,
  SQLITE_CONSTRAINT_CHECK,
]);

// How the stored rows refused the rebuild of table: on a value's type, or on
// any other constraint of the new table, such as the UNIQUE or NOT NULL of a
// key, which a reload would meet again. An INTEGER key column is the alias of
// the rowid, which skips the STRICT check, so SQLite refuses a value of
// another type there as a datatype mismatch. Any other error refuses no stored
// row, such as a host table made again WITHOUT ROWID, which has no rowid for
// the rebuild to copy, and is thrown as it is.
const refusalOf = (cause: unknown, table: SQLiteTable): 'type' | 'conflict' => {
  const result = sqliteResultCode(cause);
  if (result !== undefined) {
    if (typeRefusals.has(result.extendedCode)) return 'type';
    if (
      result.code === SQLITE_MISMATCH &&
      table.columns.some((column) => column.isRowidAlias)
    )
      return 'type';
    if (result.code === SQLITE_CONSTRAINT) return 'conflict';
  }
  throw cause;
};

export const seq = '"_elt_seq"';
export const op = '"_elt_op"';
export const version = '"_elt_row_hash"';
// The id SQLite gives each row of a table; no column takes the name.
const rowid = '_rowid_';

// What a column of a data type holds: an int64 is an integer, and each other
// type is its own.
const heldType = (dataType: string) =>
  dataType === 'int64' ? 'integer' : dataType;

// What a commit writes in the destination's own columns of each row that it
// inserts or updates: when its load began, and its number.
export type Stamp = { readonly loadedAt: string; readonly committedIn: number };

// Who claims a target: the copy, and the connection that loads it.
export type Claimant = { readonly writer: string; readonly connection: string };

// One side of a difference: a table, what tells its rows apart, and which
// of its rows count, all of them when rows is undefined.
type Side = {
  readonly table: string;
  readonly id: string;
  readonly rows?: string;
};

// One stream's load. Operations wait in connection-private TEMP tables, so
// another stream's commit never publishes them and a crash leaves nothing
// behind. As in Postgres, no transaction stays open between commits: prepare
// only refuses and stages, and each commit is one transaction that merges the
// stage with the result of applying its operations one at a time, the first
// also creating the target.
export abstract class SQLiteWriter extends Writer<'sqlite'> {
  readonly configuration: CopyConfiguration;
  readonly destination: SQLiteDestination;
  readonly table: SQLiteTable;
  // Where the target keeps the rows that its commits replace or remove.
  readonly history: SQLiteHistory;
  readonly #shapes: SQLiteShapes;
  readonly #view: SQLiteReaderView;
  readonly #description: TargetDescription;

  constructor(
    configuration: CopyConfiguration,
    destination: SQLiteDestination,
    table: SQLiteTable,
  ) {
    super(configuration.stream);
    this.configuration = configuration;
    this.destination = destination;
    this.table = table;
    this.history = new SQLiteHistory(table);
    this.#shapes = new SQLiteShapes(table);
    this.#view = new SQLiteReaderView(table, this.shown);
    this.#description = describeTarget(configuration, table.columns);
    const { missing } = this.#description;
    if (missing.length > 0)
      throw new TypeError(
        `Reader view ${table.name} needs JSON Schema descriptions for ${missing.join(', ')} of stream ${this.stream.name}`,
      );
  }

  // What the target needs before rows of its mode enter it: at its first
  // commit, once it evolves, and once a difference removed the rows that
  // leave. replacing: the first commit replaces the rows by difference, so
  // the index of the mode waits until the rows that leave are gone. A mode
  // without a key releases the index a deduplicating mode made.
  protected initialize(database: DatabaseSync, _replacing: boolean): void {
    this.dropDedupIndexes(database, null);
  }

  // Drops the deduplication indexes this library made on the target, except
  // kept.
  protected dropDedupIndexes(
    database: DatabaseSync,
    kept: string | null,
  ): void {
    for (const { name } of database
      .prepare(
        String.raw`SELECT "name" FROM sqlite_schema WHERE "type" = 'index' AND "tbl_name" = ? AND "name" LIKE '\_elt\_dedup\_%' ESCAPE '\'`,
      )
      .all(this.table.raw))
      if (name !== kept)
        database.exec(`DROP INDEX ${quoteIdentifier(String(name))}`);
  }

  // Refuses, before anything is read, stored rows the load cannot keep.
  protected inspect(_database: DatabaseSync): void {}

  // Moves the staged operations into the target, or the hidden target of a
  // reload. history keeps the rows of the target that the merge replaces or
  // removes; it is null for a hidden target, whose rows no reader saw.
  protected abstract merge(
    database: DatabaseSync,
    stage: string,
    stamp: Stamp,
    into: string,
    history: SQLiteHistory | null,
  ): void;

  // What a reload's hidden target needs once it is created, before the first
  // merge fills it, and once it takes the target's name.
  protected build(_database: DatabaseSync, _into: string): void {}
  protected adopt(_database: DatabaseSync): void {}

  // Inserts each staged record, in order.
  protected append(
    database: DatabaseSync,
    stage: string,
    { loadedAt, committedIn }: Stamp,
    into: string,
  ): void {
    database
      .prepare(
        `INSERT INTO ${into} (${this.written.join(', ')}) SELECT ${this.table.columns.map((column) => column.quotedName).join(', ')}, ?, ?, ${version} FROM ${stage} WHERE ${op} = 'R' ORDER BY ${seq}`,
      )
      .run(loadedAt, committedIn);
  }

  // An overwrite replaces the rows of the target at its first commit.
  protected get replaces(): boolean {
    return false;
  }

  // Which rows of the stage a merge into an empty table keeps, as a
  // condition on them.
  protected kept(_stage: string): string {
    return `${op} = 'R'`;
  }

  // The ids of the rows of left that no row of right matches, as multisets:
  // the k-th copy of some values on one side matches the k-th copy of the
  // same values on the other, so no key is needed.
  #unmatched(left: Side, right: Side): string {
    const numbered = ({ table, id, rows }: Side) =>
      `SELECT ${id} AS "row", ${version} AS "hash", row_number() OVER (PARTITION BY ${version} ORDER BY ${id}) AS "copy" FROM ${table}${rows === undefined ? '' : ` WHERE ${rows}`}`;
    return `SELECT "mine"."row" FROM (${numbered(left)}) AS "mine" LEFT JOIN (${numbered(right)}) AS "theirs" ON "theirs"."hash" = "mine"."hash" AND "theirs"."copy" = "mine"."copy" WHERE "theirs"."row" IS NULL`;
  }

  get #target(): Side {
    return { table: this.table.quotedRaw, id: rowid };
  }

  // The first half of replacing the rows of the target with the rows of
  // next: the history keeps each row of the target that no row of next
  // matches, and the row goes. A row with a match stays as it is, with its
  // commit and its loaded_at. What remains matches rows of next, so it fits
  // the index of the mode, which the rows that enter then fit too.
  #removeUnmatched(
    database: DatabaseSync,
    next: Side,
    committedIn: number,
    target: Side = this.#target,
  ): void {
    const { table, id } = target;
    const leaving = this.#unmatched(target, next);
    this.history.keep(
      database,
      committedIn,
      `FROM ${table} AS "_elt_old" WHERE "_elt_old".${id} IN (${leaving})`,
    );
    database.exec(`DELETE FROM ${table} WHERE ${id} IN (${leaving})`);
    this.initialize(database, false);
  }

  // Replaces the rows of the target with the records that the stage keeps,
  // by difference: each record that no row matches enters with this commit.
  #replace(
    database: DatabaseSync,
    stage: string,
    { loadedAt, committedIn }: Stamp,
  ): void {
    const staged = { table: stage, id: seq, rows: this.kept(stage) };
    this.#removeUnmatched(database, staged, committedIn);
    database
      .prepare(
        `INSERT INTO ${this.table.quotedRaw} (${this.written.join(', ')}) SELECT ${this.table.columns.map((column) => column.quotedName).join(', ')}, ?, ?, ${version} FROM ${stage} WHERE ${seq} IN (${this.#unmatched(staged, this.#target)}) ORDER BY ${seq}`,
      )
      .run(loadedAt, committedIn);
  }

  // Copies each row of the target into its history, as replaced in commit
  // replacedIn.
  #keepRows(database: DatabaseSync, replacedIn: number): void {
    this.history.keep(
      database,
      replacedIn,
      `FROM ${this.table.quotedRaw} AS "_elt_old"`,
    );
  }

  private get hash(): string {
    return hash('sha256', this.table.location);
  }

  // What a reader sees of each row, its reader view's columns: the stream's
  // columns and loaded_at, none of the internal ones.
  protected get shown(): string[] {
    return [
      ...this.table.columns.map((column) => column.quotedName),
      '"loaded_at"',
    ];
  }

  // What a commit writes into each row: what a reader sees, the commit's
  // number, and the hash of its values.
  protected get written(): string[] {
    return [...this.shown, '"committed_in"', version];
  }

  protected encode(record: unknown): SQLInputValue[] {
    return this.table.columns.map((column) => column.encode(record));
  }

  // The columns and values of a deletion's stage row. Only a load that
  // identifies rows by key can remove one.
  protected deletionColumns(
    _operation: DeleteOperation,
  ): readonly [readonly SQLiteColumn[], SQLInputValue[]] {
    throw new TypeError('Only deduplicating loads can apply deletions');
  }

  // Refuses, before anything is read, a target another writer owns.
  #refuse(database: DatabaseSync, writer: string): void {
    const owner = database
      .prepare(
        `SELECT "writer" FROM ${writersTable} WHERE "target" = ? AND "target" IN (SELECT lower("name") FROM sqlite_schema WHERE "type" = 'table')`,
      )
      .get(this.table.location)?.writer;
    if (owner !== undefined && owner !== writer)
      throw new TargetOwnedError(this.table.name, String(owner), writer);
  }

  // Records the owner with the target's first commit, in its transaction. The
  // owner lives in _elt_writers, beside the table it guards; a dropped table
  // releases it, since nothing it held remains.
  // Prepare refused an owner it found, but another writer that prepared at
  // the same time can have committed since: its owner refuses this commit,
  // which then leaves neither its rows nor its checkpoint.
  private own(database: DatabaseSync, { writer, connection }: Claimant): void {
    database.exec(
      `DELETE FROM ${writersTable} WHERE "target" NOT IN (SELECT lower("name") FROM sqlite_schema WHERE "type" = 'table')`,
    );
    database
      .prepare(
        `INSERT INTO ${writersTable} ("target", "writer") VALUES (?, ?) ON CONFLICT ("target") DO NOTHING`,
      )
      .run(this.table.location, writer);
    const owner = database
      .prepare(`SELECT "writer" FROM ${writersTable} WHERE "target" = ?`)
      .get(this.table.location)?.writer;
    if (owner !== writer)
      throw new TargetOwnedError(this.table.name, String(owner), writer);
    recordCopy(database, {
      connection,
      stream: this.stream.name,
      writer,
      location: this.table.location,
      relation: this.table.name,
      files: storedFileFields(this.configuration),
    });
  }

  private exists(database: DatabaseSync, location: string): boolean {
    return (
      database
        .prepare(
          `SELECT 1 FROM sqlite_schema WHERE "type" = 'table' AND lower("name") = ?`,
        )
        .get(location) !== undefined
    );
  }

  // The field's values that a row of the tables or of the history holds:
  // while a reload is open, the rows of the target and of its hidden target
  // both still refer to files.
  private values(
    database: DatabaseSync,
    tables: () => readonly string[],
  ): FieldValues {
    const { table } = this;
    const referenced = (column: SQLiteColumn) =>
      this.#referenced(database, column, tables());
    return async function* (field) {
      const column = table.columns.find((column) => column.field === field);
      if (column === undefined)
        throw new TypeError(`Unknown target field: ${field}`);
      for (const row of database.prepare(referenced(column)).iterate())
        yield row.value;
    };
  }

  // A clear that empties a table is a change readers see, so it is a load of
  // one numbered commit. It forgets the rows it removes: the history keeps
  // none of them, and each position before the clear expires, as no reading
  // can read it exactly. It empties the table in the transaction that resets
  // the copy's checkpoint, on the connection of that transaction (elt ADR
  // 0054).
  override async clear(
    { writer, clock, connection, reset }: Clearing<'sqlite'>,
    committed?: (values: FieldValues) => Promise<void>,
  ): Promise<void> {
    using database = open(this.destination.path, { timeout: busyTimeout });
    // The host applied the warehouse declaration; a clear only checks it.
    warehouse.check(database);
    await reset(({ connection: transaction }) => {
      const owner = transaction
        .prepare(`SELECT "writer" FROM ${writersTable} WHERE "target" = ?`)
        .get(this.table.location)?.writer;
      if (owner !== undefined && owner !== writer)
        throw new TargetOwnedError(this.table.name, String(owner), writer);
      // Emptied, not dropped: views built on the table keep working.
      if (this.exists(transaction, this.table.location)) {
        const cleared = SQLiteLoad.once(transaction, connection, {
          clock,
          retention: this.destination.retention,
        });
        transaction.exec(`DELETE FROM ${this.table.quotedRaw}`);
        expire(transaction, cleared, 'clear');
        // Clearing a copy also abandons the reload it left open.
        this.#dropHidden(transaction);
        this.#reloaded(transaction);
      }
      transaction
        .prepare(`DELETE FROM ${writersTable} WHERE "target" = ?`)
        .run(this.table.location);
      return undefined;
    });
    database.exec('BEGIN IMMEDIATE');
    try {
      await committed?.(this.values(database, () => [this.table.raw]));
      database.exec('ROLLBACK');
    } catch (error) {
      if (database.isTransaction) database.exec('ROLLBACK');
      throw error;
    }
  }

  // What the raw table, its reader view and their columns say to readers,
  // rewritten with every load so they follow the stream's schema. The reader
  // view describes only the columns it shows.
  private describe(database: DatabaseSync): void {
    const dataTypes = new Map([
      ...this.table.columns.map(
        ({ name, dataType }) => [name, dataType] as const,
      ),
      ['loaded_at', 'timestamp'] as const,
      ['committed_in', 'integer'] as const,
    ]);
    const described = (descriptions: Readonly<Record<string, string | null>>) =>
      Object.fromEntries(
        Object.entries(descriptions).map(([name, description]) => [
          name,
          { description, dataType: dataTypes.get(name) },
        ]),
      );
    const shown = {
      ...this.#description.columns,
      loaded_at:
        'Start time of the load that wrote these values of the row. A deduplicating load, an overwrite or a reload that brings the same values leaves the row, and its loaded_at, as they are. Not the source modification time or the most recent successful sync.',
    };
    describe(
      database,
      this.table.raw,
      this.#description.table,
      described({
        ...shown,
        committed_in:
          'Number of the commit that last wrote this row: the row of _elt_commits with this number tells when, and in which load.',
      }),
    );
    this.#view.describe(database, this.#description.table, described(shown));
  }

  // The target as its first commit makes it: its owner, the table, the shapes
  // of its columns, its history, the index its mode owns, its reader view and
  // its descriptions.
  #create(
    database: DatabaseSync,
    claimant: Claimant,
    replacing: boolean,
  ): void {
    this.own(database, claimant);
    database.exec(this.table.createTableSQL);
    this.#shapes.record(database, this.table.raw);
    this.history.create(database, this.written);
    this.initialize(database, replacing);
    this.#view.install(database);
    this.describe(database);
  }

  // The rows of one partition, or every row when the stream is not
  // partitioned, as a WHERE clause over the target's or the stage's columns.
  #scope(partition: Partition | null): [string, SQLInputValue[]] {
    if (partition === null) return ['', []];
    const [condition, values] = this.#partition(partition);
    return [` WHERE ${condition}`, values];
  }

  // The rows of any of the partitions, as a condition over the target's or
  // the stage's columns: NULL for a row that does not name its partition,
  // such as a staged DELETE whose key leaves the partition out.
  #within(partitions: readonly Partition[]): [string, SQLInputValue[]] {
    const each = partitions.map((partition) => this.#partition(partition));
    return [
      each.length === 0
        ? 'FALSE'
        : each.map(([condition]) => `(${condition})`).join(' OR '),
      each.flatMap(([, values]) => values),
    ];
  }

  #partition(partition: Partition): [string, SQLInputValue[]] {
    const columns = Object.keys(partition).map((field) => {
      const column = this.table.columns.find(
        (column) => column.field === field,
      );
      if (column === undefined)
        throw new TypeError(
          `Resetting a partition requires destination column ${field}`,
        );
      return column;
    });
    return [
      columns.map((column) => `${column.quotedName} = ?`).join(' AND '),
      columns.map((column) => column.encode(partition)),
    ];
  }

  // The partitions that an open reload of the target reloads are in
  // _elt_reloads, written in the commit that opens or continues the reload,
  // so a run that resumes the reload continues it. A reload of the whole
  // stream has no row.
  #reloading(database: DatabaseSync): Reloads {
    const partitions = database
      .prepare(`SELECT "partitions" FROM ${reloadsTable} WHERE "target" = ?`)
      .get(this.table.location)?.partitions;
    return typeof partitions === 'string'
      ? new SomePartitions(readPartitions(this.stream, JSON.parse(partitions)))
      : wholeStream;
  }

  #reload(database: DatabaseSync, reloads: Reloads): void {
    if (!(reloads instanceof SomePartitions)) {
      this.#reloaded(database);
      return;
    }
    database
      .prepare(
        `INSERT INTO ${reloadsTable} ("target", "partitions") VALUES (?, ?) ON CONFLICT ("target") DO UPDATE SET "partitions" = excluded."partitions"`,
      )
      .run(this.table.location, JSON.stringify(reloads.partitions));
  }

  #reloaded(database: DatabaseSync): void {
    database
      .prepare(`DELETE FROM ${reloadsTable} WHERE "target" = ?`)
      .run(this.table.location);
  }

  #dropHidden(database: DatabaseSync): void {
    database.exec(
      `DROP TABLE IF EXISTS ${quoteIdentifier(this.table.hiddenName)}`,
    );
    this.#shapes.forget(database, this.table.hiddenName);
  }

  // Whether the table stored under the name has the definition, by the text
  // SQLite keeps of its CREATE TABLE, which a CHECK alone can change, and the
  // shapes of the stream's lists and objects, which that text does not say.
  #defined(
    database: DatabaseSync,
    name: string,
    definition: string,
  ): StoredFit {
    const stored = database
      .prepare('SELECT "sql" FROM sqlite_schema WHERE lower("name") = lower(?)')
      .get(name);
    if (stored === undefined) return 'missing';
    return stored.sql === `CREATE TABLE ${definition}` &&
      changedShapes(
        this.table.columns,
        this.#shapes.stored(database, name),
        identifiers,
      ).size === 0
      ? 'fits'
      : 'stale';
  }

  // Whether the raw table is the table the stream needs, with its columns in
  // any order and with any column that the stream no longer has, as an evolve
  // keeps it.
  #rawFit(database: DatabaseSync): StoredFit {
    const { raw, quotedRaw } = this.table;
    return this.#defined(
      database,
      raw,
      this.table.fitting(quotedRaw, this.#shapes.stored(database, raw)),
    );
  }

  // Whether the target is the one the stream needs: its raw table, and its
  // reader view, which shows the columns of the stream alone.
  #targetFit(database: DatabaseSync): StoredFit {
    const raw = this.#rawFit(database);
    return raw === 'fits' && !this.#view.fits(database) ? 'stale' : raw;
  }

  // Whether the hidden target is the one that a reload of the stream makes,
  // which has no other column.
  #hiddenFit(database: DatabaseSync): StoredFit {
    return this.#defined(
      database,
      this.table.hiddenName,
      this.table.definition(quoteIdentifier(this.table.hiddenName)),
    );
  }

  // SQLite's ALTER TABLE cannot change the type or the CHECK of a column, so
  // the table is made again, as https://www.sqlite.org/lang_altertable.html
  // (Making Other Kinds Of Table Schema Changes) gives, in the order of
  // @zukhruf/schema-drift (docs/copied-table-rebuild-from-schema-drift.md):
  // the stored table is renamed away, the new definition is made under its
  // name, so a value that the definition refuses fails naming the table, the
  // stored columns are copied by name with the rowid of each row, and the old
  // table is dropped. The columns of kept, which the stream no longer has, are
  // in the new table too, and those of emptied, by their keys, are not copied.
  // With legacy_alter_table on, the rename leaves each view that names the
  // table naming the new one; a view that compiled before and does not now
  // fails the caller's #keepingViews. SQLite keeps the pragma after a
  // rollback, so its old value comes back in any case.
  #rebuild(
    database: DatabaseSync,
    stored: readonly StoredColumn[],
    kept: readonly string[],
    emptied: ReadonlySet<string>,
  ): void {
    const old = `${this.table.raw}_${randomUUID().replaceAll('-', '')}`;
    const legacy = Number(
      database.prepare('PRAGMA legacy_alter_table').get()?.legacy_alter_table,
    );
    database.exec('PRAGMA legacy_alter_table = ON');
    try {
      database.exec(
        `ALTER TABLE ${this.table.quotedRaw} RENAME TO ${quoteIdentifier(old)}`,
      );
    } finally {
      database.exec(`PRAGMA legacy_alter_table = ${legacy}`);
    }
    database.exec(
      `CREATE TABLE ${this.table.definition(
        this.table.quotedRaw,
        stored.filter(({ name }) => kept.includes(name)),
      )}`,
    );
    const copied = [
      rowid,
      ...stored
        .filter(({ name }) => !emptied.has(identifiers.key(name)))
        .map(({ name }) => quoteIdentifier(name)),
    ].join(', ');
    database.exec(
      `INSERT INTO ${this.table.quotedRaw} (${copied}) SELECT ${copied} FROM ${quoteIdentifier(old)}`,
    );
    database.exec(`DROP TABLE ${quoteIdentifier(old)}`);
  }

  // Changes the table with the reader view dropped, then installs the reader
  // view of the new shape and fails, naming the view, on the first view that
  // compiled before the change and does not now, over the table or over its
  // reader view, so the caller's transaction rolls everything back.
  #keepingViews(
    database: DatabaseSync,
    change: 'evolve' | 'swap',
    alter: () => void,
  ): void {
    const views = this.#compiling(database);
    this.#view.drop(database);
    alter();
    this.#view.install(database);
    this.#stillCompile(database, views, change);
  }

  // The views of the database that compile, so a change of the table can
  // tell a view it breaks from one that was broken before it. A View of the
  // pipeline, which derived_status records, is left out: the pipeline
  // publishes it again from its current SQL after the pass.
  #compiling(database: DatabaseSync): string[] {
    return database
      .prepare(
        `SELECT "name" FROM sqlite_schema WHERE "type" = 'view' AND lower("name") NOT IN (SELECT lower("dataset") FROM ${derivedStatus} WHERE "kind" = 'view')`,
      )
      .all()
      .map(({ name }) => String(name))
      .filter((view) => {
        try {
          database.prepare(`SELECT * FROM ${quoteIdentifier(view)} WHERE 0`);
          return true;
        } catch {
          return false;
        }
      });
  }

  // Fails, naming the first view the change broke, so its transaction rolls
  // the table back to what the view reads.
  #stillCompile(
    database: DatabaseSync,
    views: readonly string[],
    change: 'evolve' | 'swap',
  ): void {
    for (const view of views)
      try {
        database.prepare(`SELECT * FROM ${quoteIdentifier(view)} WHERE 0`);
      } catch (error) {
        throw new Error(`The ${change} breaks the view ${view}.`, {
          cause: error,
        });
      }
  }

  // Every stored file of the column that a row of the tables or of the
  // history refers to, as a SELECT of "value". A row of the history keeps its
  // file for a reading as of a position before the commit that replaced the
  // row. A table without the column refers to none of its files: the target
  // while a reload adds the column, a history that has kept no row since, or
  // a target that a clear finds never loaded.
  #referenced(
    database: DatabaseSync,
    column: SQLiteColumn,
    tables: readonly string[],
  ): string {
    const selects = [...tables, this.history.name]
      .filter(
        (table) =>
          database
            .prepare(
              'SELECT 1 FROM pragma_table_info(?) WHERE name = ? COLLATE NOCASE',
            )
            .get(table, column.name) !== undefined,
      )
      .map(
        (table) =>
          `SELECT ${column.quotedName} AS "value" FROM ${quoteIdentifier(table)} WHERE ${column.quotedName} IS NOT NULL`,
      );
    // With no such table yet, no row refers to a file: a query of no rows.
    return selects.length === 0
      ? 'SELECT NULL AS "value" WHERE 0'
      : selects.join(' UNION ');
  }

  // Keeps in the history, in a commit of its own, each row with a value in one
  // of the columns that the new shape stores as another type or shape: the
  // rebuild changes or empties the value, so the row is a new version. Its row
  // hash counted the old value, so evolve sets the hash to NULL, which matches
  // no record until a commit writes the row again. A column that the shape adds
  // is NULL in each row, which a row hash does not count, and one that the
  // stream no longer has keeps its values, so neither makes a new version.
  // Gives the number of the commit, if any.
  #keepChanged(
    database: DatabaseSync,
    load: SQLiteLoad,
    changed: readonly SQLiteColumn[],
  ): number | undefined {
    if (changed.length === 0) return undefined;
    const rows = changed
      .map(({ quotedName }) => `${quotedName} IS NOT NULL`)
      .join(' OR ');
    const committedIn = load.commit();
    this.history.keep(
      database,
      committedIn,
      `FROM ${this.table.quotedRaw} AS "_elt_old" WHERE ${rows}`,
    );
    database
      .prepare(
        `UPDATE ${this.table.quotedRaw} SET "committed_in" = ?, "loaded_at" = ? WHERE ${rows}`,
      )
      .run(committedIn, load.loadedAt);
    return committedIn;
  }

  // Refuses the stored rows when one holds a value of a column whose shape
  // changed, from or to a list or an object: whether the value has the new
  // shape is not checked. A column that is NULL in every row takes any shape.
  #refuseChangedShapes(
    database: DatabaseSync,
    changed: Iterable<readonly [column: string, difference: string]>,
  ): void {
    for (const [column, difference] of changed) {
      const storedValue = database
        .prepare(
          `SELECT 1 FROM ${this.table.quotedRaw} WHERE ${quoteIdentifier(column)} IS NOT NULL LIMIT 1`,
        )
        .get();
      if (storedValue !== undefined)
        throw new StoredRowsRefusedError(
          this.table.quotedRaw,
          this.stream.name,
          'type',
          new TypeError(difference),
        );
    }
  }

  // Brings a stored target the stream no longer fits to its shape, keeping
  // every row and every column: a column the stream added is NULL in each row,
  // and one it no longer has stays in the raw table with its values, while the
  // reader view, made again, shows the columns of the stream. A stream that
  // only lost columns, or that has one again as it was, needs no rebuild. A
  // column that it has again as another type or shape is emptied: its values
  // are of the column it lost. SQLite stores a date or an exact decimal as
  // TEXT too, so the type that the loads recorded tells it, and the declared
  // one for a column that a host added. A changed shape of a list or an object
  // over a stored value of a column the stream kept, or a value the new
  // definition refuses, fails the load, naming the column, and the savepoint
  // leaves the target as it was, unless afterRefusal reloads the stream from
  // its upstream instead, into a hidden table that complete() swaps in (ADR
  // 0052). The mode index goes with the old table, so the rebuild makes it
  // again.
  #evolve(database: DatabaseSync, load: SQLiteLoad): 'load' | 'reload' {
    const stored = this.#shapes.stored(database, this.table.raw);
    const { kept, returning } = keptColumns(
      this.table.columns,
      stored,
      this.#view.stored(database),
      identifiers,
    );
    const reshaped = changedShapes(this.table.columns, stored, identifiers);
    const types = new Map(
      stored.map(({ name, type }) => [identifiers.key(name), type]),
    );
    const recorded = describedTypes(database, this.table.raw);
    const retyped = ({ name, storageType, dataType }: SQLiteColumn) => {
      const key = identifiers.key(name);
      const type = types.get(key);
      if (type === undefined) return false;
      return (
        type !== storageType ||
        (returning.has(name) &&
          heldType(recorded.get(key) ?? type.toLowerCase()) !==
            heldType(dataType))
      );
    };
    const changed = this.table.columns.filter(
      (column) => reshaped.has(column.name) || retyped(column),
    );
    const emptied = new Set(
      changed
        .filter(({ name }) => returning.has(name))
        .map(({ name }) => identifiers.key(name)),
    );
    try {
      this.#refuseChangedShapes(
        database,
        [...reshaped].filter(([column]) => !returning.has(column)),
      );
      transaction(
        database,
        () => {
          this.#keepingViews(database, 'evolve', () => {
            if (emptied.size === 0 && this.#rawFit(database) === 'fits') return;
            this.dropDedupIndexes(database, null);
            const changedIn = this.#keepChanged(database, load, changed);
            try {
              this.#rebuild(database, stored, kept, emptied);
            } catch (cause) {
              throw new StoredRowsRefusedError(
                this.table.quotedRaw,
                this.stream.name,
                refusalOf(cause, this.table),
                cause,
              );
            }
            this.#shapes.record(database, this.table.raw);
            if (changedIn !== undefined)
              database
                .prepare(
                  `UPDATE ${this.table.quotedRaw} SET ${version} = NULL WHERE "committed_in" = ?`,
                )
                .run(changedIn);
            this.initialize(database, false);
          });
          this.describe(database);
        },
        { mode: 'immediate' },
      );
      return 'load';
    } catch (error) {
      if (!(error instanceof StoredRowsRefusedError)) throw error;
      return afterRefusal({
        error,
        stream: this.stream,
        destinationSyncMode: this.configuration.destinationSyncMode,
      });
    }
  }

  // Replaces the rows of the target with the rows of the hidden target, by
  // difference, in place: the table keeps its indexes, triggers and reader
  // view. Each row of the hidden target that no row matches enters with this
  // commit, and the loaded_at of the load that wrote it.
  #reloadInPlace(
    database: DatabaseSync,
    hidden: string,
    committedIn: number,
    target: Side = this.#target,
  ): void {
    const reloaded = { table: hidden, id: rowid };
    this.#removeUnmatched(database, reloaded, committedIn, target);
    database
      .prepare(
        `INSERT INTO ${this.table.quotedRaw} (${this.written.join(', ')}) SELECT ${this.table.columns.map((column) => column.quotedName).join(', ')}, "loaded_at", ?, ${version} FROM ${hidden} WHERE ${rowid} IN (${this.#unmatched(reloaded, target)}) ORDER BY ${rowid}`,
      )
      .run(committedIn);
    this.#dropHidden(database);
  }

  // Gives a completed reload of some partitions their rows of the hidden
  // target, in place and by difference: the rows of the target in those
  // partitions are replaced as #reloadInPlace replaces a whole target, and
  // the rows of every other partition stay as they are.
  #reloadPartitionsInPlace(
    database: DatabaseSync,
    hidden: string,
    partitions: readonly Partition[],
    committedIn: number,
  ): void {
    const scoped = quoteIdentifier(`_elt_reloaded_${this.hash}`);
    const [within, values] = this.#within(partitions);
    database.exec(`DROP TABLE IF EXISTS temp.${scoped}`);
    database
      .prepare(
        `CREATE TEMP TABLE ${scoped} AS SELECT ${rowid} AS "row" FROM ${this.table.quotedRaw} WHERE ${within}`,
      )
      .run(...values);
    this.#reloadInPlace(database, hidden, committedIn, {
      ...this.#target,
      rows: `${rowid} IN (SELECT "row" FROM temp.${scoped})`,
    });
    database.exec(`DROP TABLE temp.${scoped}`);
  }

  // Replaces the target with the hidden target, whose rows readers see from
  // this commit on, once the history keeps every row of the target. The
  // columns that the stream no longer has go with the old table. These
  // are steps 6 and 7 of https://www.sqlite.org/lang_altertable.html (Making
  // Other Kinds Of Table Schema Changes): drop the table, then rename the new
  // one into its name. Since SQLite 3.25 that rename parses every view to
  // rewrite its references, and fails on a view that reads the reader view,
  // which is dropped until the caller installs it again (#7550). Nothing
  // names the hidden target, so the rename has no reference to rewrite: with
  // legacy_alter_table on, as that page's compatibility note gives, it
  // renames the table, its indexes and its triggers only. SQLite keeps the
  // pragma after a rollback, so its old value comes back in any case. The
  // legacy rename checks no view, so #keepingViews checks them.
  #swap(database: DatabaseSync, hidden: string, committedIn: number): void {
    database
      .prepare(`UPDATE ${hidden} SET "committed_in" = ?`)
      .run(committedIn);
    this.#keepingViews(database, 'swap', () => {
      if (this.exists(database, this.table.location))
        this.#keepRows(database, committedIn);
      database.exec(`DROP TABLE IF EXISTS ${this.table.quotedRaw}`);
      const legacy = Number(
        database.prepare('PRAGMA legacy_alter_table').get()?.legacy_alter_table,
      );
      database.exec('PRAGMA legacy_alter_table = ON');
      try {
        database.exec(
          `ALTER TABLE ${hidden} RENAME TO ${this.table.quotedRaw}`,
        );
      } finally {
        database.exec(`PRAGMA legacy_alter_table = ${legacy}`);
      }
      this.#shapes.forget(database, this.table.hiddenName);
      this.#shapes.forget(database, this.table.raw);
      this.#shapes.record(database, this.table.raw);
    });
    this.adopt(database);
  }

  // Refuses, in one short transaction, a target another writer owns, a
  // reader view not its own and stored rows it cannot keep, evolves a stored
  // table the stream no longer fits unless the load overwrites it, or the
  // stream lists every row, its load keeps no past sync's rows (not append)
  // and the new type refuses its rows, which reload, and stages in TEMP.
  // Nothing else reaches the database until a commit. A load into the target
  // creates it, or adopts the stored one, at its first commit; a reload
  // leaves it to readers as it is, merges into a hidden target from its first
  // commit, and gives its rows to the target at complete().
  prepare(
    load: SQLiteLoad,
    { writer, connection, reloading }: Claimant & { reloading: boolean },
  ): Stage<'sqlite'> {
    const { database, loadedAt } = load;
    const name = quoteIdentifier(`_elt_stage_${this.hash}`);
    const stage = `temp.${name}`;
    // The rows of a commit that belong to the partitions a reload reloads.
    const reloadName = quoteIdentifier(`_elt_reload_stage_${this.hash}`);
    const reloadStage = `temp.${reloadName}`;
    const hidden = quoteIdentifier(this.table.hiddenName);
    const staging = (table: string) =>
      `CREATE TEMP TABLE ${table} (${seq} INTEGER PRIMARY KEY, ${op} TEXT NOT NULL, ${this.table.columns.map((column) => `${column.quotedName} ${column.storageType}`).join(', ')}, ${version} TEXT)`;
    let mode: ReloadMode;
    // What an open reload reloads; the whole stream until a RESET of a
    // partition opens one.
    let reloads: Reloads = wholeStream;
    const open = (at: ReloadMode) => at === 'reload' || at === 'continue';
    const into = () => (open(mode) ? hidden : this.table.quotedRaw);
    const tables = () =>
      [this.table.raw, ...(open(mode) ? [this.table.hiddenName] : [])].filter(
        (table) => this.exists(database, identifiers.key(table)),
      );
    mode = transaction(
      database,
      () => {
        this.#refuse(database, writer);
        this.#view.refuse(database);
        let next = reloadMode({
          reloading,
          destinationSyncMode: this.configuration.destinationSyncMode,
          target: this.#targetFit(database),
          hidden: this.#hiddenFit(database),
        });
        // A hidden target no reload continues is a leftover readers never saw.
        if (next === 'continue') reloads = this.#reloading(database);
        else {
          this.#dropHidden(database);
          this.#reloaded(database);
        }
        if (next === 'evolve') next = this.#evolve(database, load);
        if (next === 'load' && !this.replaces) this.inspect(database);
        database.exec(`DROP TABLE IF EXISTS ${stage}`);
        database.exec(staging(name));
        database.exec(`DROP TABLE IF EXISTS ${reloadStage}`);
        database.exec(staging(reloadName));
        return next;
      },
      { mode: 'immediate' },
    );
    const fresh = mode === 'create' || mode === 'reload';
    // The reload as the last commit left it, which a discard goes back to.
    let committed: { readonly mode: ReloadMode; readonly reloads: Reloads } = {
      mode,
      reloads,
    };
    const columns = this.table.columns.map((column) => column.quotedName);
    const record = database.prepare(
      `INSERT INTO ${stage} (${op}, ${columns.join(', ')}, ${version}) VALUES ('R', ${columns.map(() => '?').join(', ')}, ?)`,
    );
    // Partitions the stage dropped, which the next commit empties in the
    // table it merges into.
    let resets: Partition[] = [];
    const drop = () => {
      database.exec(`DELETE FROM ${stage}`);
      resets = [];
    };
    // The first commit claims the target: it owns the hidden target of a
    // reload, or creates or adopts the table. Later commits find it claimed.
    // Returns whether the commit replaces the rows of the target with the
    // stage's.
    const claimTarget = () => {
      if (open(mode)) {
        this.own(database, { writer, connection });
        return false;
      }
      this.#create(database, { writer, connection }, this.replaces);
      return this.replaces;
    };
    const claimed = () => false;
    let claim = claimTarget;
    return {
      fresh,
      get reloading() {
        return open(mode);
      },
      values: this.values(database, tables),
      apply: async (operation) => {
        if (operation.type === 'RESET') {
          const { partition } = operation;
          if (partition === null) {
            // The whole stream starts over in a new hidden target.
            drop();
            mode = 'reload';
            reloads = wholeStream;
            return;
          }
          const [rows, values] = this.#scope(partition);
          database.prepare(`DELETE FROM ${stage}${rows}`).run(...values);
          resets.push(partition);
          // The partition starts over in a hidden target, and readers see its
          // rows as they were until the stream ends. An overwrite replaces
          // the whole target anyway.
          if (this.replaces) return;
          if (mode === 'load') {
            mode = 'reload';
            reloads = new SomePartitions([partition]);
          } else if (open(mode) && reloads instanceof SomePartitions)
            reloads = reloads.with(partition);
          return;
        }
        if (operation.type === 'DELETE') {
          const [columns, values] = this.deletionColumns(operation);
          database
            .prepare(
              `INSERT INTO ${stage} (${op}, ${columns.map((column) => column.quotedName).join(', ')}) VALUES ('D', ${columns.map(() => '?').join(', ')})`,
            )
            .run(...values);
          return;
        }
        const values = this.encode(operation.data);
        record.run(...values, rowHash(this.table.columns, values));
      },
      // Each commit is one transaction, the checkpoint's when one commits
      // with it; a failed one leaves the database as the last commit left it.
      commit: async (checkpoint) => {
        const merge = () =>
          transaction(
            database,
            () => {
              const committedIn = load.commit();
              if (mode === 'reload') {
                this.#dropHidden(database);
                database.exec(`CREATE TABLE ${this.table.definition(hidden)}`);
                this.#shapes.record(database, this.table.hiddenName);
                this.build(database, hidden);
              }
              if (open(mode)) this.#reload(database, reloads);
              const replacing = claim();
              // The rows of a hidden target were never shown, so only the
              // target keeps the rows a commit replaces.
              const history = open(mode) ? null : this.history;
              for (const partition of resets) {
                const [rows, values] = this.#scope(partition);
                history?.keep(
                  database,
                  committedIn,
                  `FROM ${into()} AS "_elt_old"${rows}`,
                  values,
                );
                database.prepare(`DELETE FROM ${into()}${rows}`).run(...values);
              }
              const stamp = { loadedAt, committedIn };
              if (replacing) this.#replace(database, stage, stamp);
              else if (open(mode) && reloads instanceof SomePartitions) {
                // The rows of the reloaded partitions go to the hidden target,
                // the others to the target. A DELETE whose key does not name
                // its partition goes to both, so the reload cannot bring back
                // a row that the source deleted.
                const [within, values] = this.#within(reloads.partitions);
                database
                  .prepare(
                    `INSERT INTO ${reloadStage} SELECT * FROM ${stage} WHERE (${within}) IS TRUE OR (${op} = 'D' AND (${within}) IS NULL)`,
                  )
                  .run(...values, ...values);
                database
                  .prepare(`DELETE FROM ${stage} WHERE (${within}) IS TRUE`)
                  .run(...values);
                this.merge(
                  database,
                  stage,
                  stamp,
                  this.table.quotedRaw,
                  this.history,
                );
                this.merge(database, reloadStage, stamp, hidden, null);
                database.exec(`DELETE FROM ${reloadStage}`);
              } else this.merge(database, stage, stamp, into(), history);
              drop();
            },
            { mode: 'immediate' },
          );
        if (checkpoint === undefined) merge();
        else
          await checkpoint(() => {
            merge();
            return undefined;
          });
        claim = claimed;
        // Its first commit made the hidden target, so the reload continues.
        if (mode === 'reload') mode = 'continue';
        committed = { mode, reloads };
      },
      // The swap is one transaction, the checkpoint's when one commits with
      // it.
      complete: async (checkpoint) => {
        if (!open(mode)) return;
        const swap = () =>
          transaction(
            database,
            () => {
              // Readers see the rows from this commit on, and the rows of the
              // target it replaces up to it.
              const committedIn = load.commit();
              this.history.create(database, this.written);
              // A target of another shape cannot take the rows of the hidden
              // target in place. A reload of partitions keeps the target's
              // shape: prepare evolves a stored target before it loads.
              const fits = this.#targetFit(database) === 'fits';
              if (reloads instanceof SomePartitions && fits)
                this.#reloadPartitionsInPlace(
                  database,
                  hidden,
                  reloads.partitions,
                  committedIn,
                );
              else if (reloads instanceof SomePartitions)
                throw new TypeError(
                  `${this.table.quotedRaw} changed its shape while some of its partitions reloaded; clear the copy to load it again`,
                );
              else if (fits) this.#reloadInPlace(database, hidden, committedIn);
              else this.#swap(database, hidden, committedIn);
              this.#reloaded(database);
              this.#view.install(database);
              this.describe(database);
            },
            { mode: 'immediate' },
          );
        if (checkpoint === undefined) swap();
        else
          await checkpoint(() => {
            swap();
            return undefined;
          });
        mode = 'load';
        reloads = wholeStream;
        committed = { mode, reloads };
      },
      // A RESET that no commit took is undone with the operations after it:
      // the source's checkpoint does not know it.
      discard: async () => {
        drop();
        ({ mode, reloads } = committed);
      },
      [Symbol.asyncDispose]: async () => {
        drop();
        database.exec(`DROP TABLE ${stage}`);
        database.exec(`DROP TABLE ${reloadStage}`);
      },
    };
  }
}
