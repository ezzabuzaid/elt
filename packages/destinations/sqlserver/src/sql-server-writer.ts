import { hash } from 'node:crypto';

import {
  SqlServerError,
  SqlServerInvalidInputValueError,
  SqlServerNullConstraintViolationError,
  type SqlServerQueryable,
} from '@zukhruf/sql/sqlserver';

import {
  type Clearing,
  type CopyConfiguration,
  type DeleteOperation,
  FieldShape,
  type FieldValues,
  type Partition,
  type ReloadMode,
  type Reloads,
  SomePartitions,
  type Stage,
  type StoredColumnShape,
  StoredRowsRefusedError,
  TargetOwnedError,
  Writer,
  afterRefusal,
  changedShapes,
  describeTarget,
  errorMessage,
  keptColumns,
  readPartitions,
  reloadMode,
  wholeStream,
} from '@eltjs/elt';
import type { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import type { EncodedValue, SqlServerColumn } from './sql-server-column.ts';
import { takeLock, waitingAtMost } from './sql-server-connection.ts';
import { refreshDependents } from './sql-server-dependents.ts';
import { TargetDescriptions } from './sql-server-descriptions.ts';
import {
  type StoredColumn,
  hiddenFit,
  shownColumns,
  storedColumns,
  targetFit,
} from './sql-server-fit.ts';
import { TargetHistory, rowHash } from './sql-server-history.ts';
import { identifiers, quote } from './sql-server-identifiers.ts';
import {
  type SqlServerLoad,
  reloadStagePrefix,
  stagePrefix,
} from './sql-server-load.ts';
import {
  commitOnce,
  databaseCopy,
  expireBefore,
  forgetCommit,
  giveEpoch,
} from './sql-server-numbering.ts';
import { TargetReaderView } from './sql-server-reader-view.ts';
import { inWarehouse, marts, warehouse } from './sql-server-schemas.ts';
import { forgetShapes, recordShapes } from './sql-server-shapes.ts';
import type { SqlServerTable } from './sql-server-table.ts';
import {
  warehouse as declaration,
  reloadsTable,
  writersTable,
} from './sql-server-warehouse.ts';

// A batch goes to the stage at 1,000 rows or 16 MiB of JSON, whichever comes
// first, as one parameter that OPENJSON reads (ADR 0011).
const batchSize = 1000;
const batchBytes = 16 * 2 ** 20;
export const seq = '[_elt_seq]';
// R for a record, D for a deletion of its key.
export const op = '[_elt_op]';
export const version = '[_elt_row_hash]';
export const keyHash = '[_elt_key_hash]';
const rowNumber = '[_elt_row]';

// One side of a difference: a table, what tells its rows apart, and which
// of its rows count, all of them when rows is undefined.
type Side = {
  readonly table: string;
  readonly id: string;
  readonly rows?: string;
};

// How long the swap of a reload, or a change of shape in place, waits for a
// reader of the target before the copy fails until its next run.
const swapTimeout = 3000;

// The numbers of a conversion of a stored value, in the check of
// #refuseInexactCast or in the ALTER of a column's type, that @zukhruf/sql
// gives no class of their own: a number out of the new type's range (8115,
// whose SqlServerValueOutOfRangeError also takes 56 other numbers), and a type
// with no conversion from the old one (257 implicit, 529 explicit).
const typeRefusals: ReadonlySet<number> = new Set([8115, 257, 529]);

// How the stored rows refused the evolve: on a value's type, text that does
// not convert or that is no date or time, or on a conflict that a reload
// would meet again, a null in a column that becomes NOT NULL. Any other error
// is thrown as it is: a refusal that #alter or #refuseInexactCast already
// raised, or an error that refuses no stored row, such as a TypeError that
// names a view, a reader that holds the table past swapTimeout (1222), a
// deadlock (1205) or an index or a CHECK of the host on a column that the
// change converts or makes again (5074).
const refusalOf = (cause: unknown): 'type' | 'conflict' => {
  if (cause instanceof SqlServerInvalidInputValueError) return 'type';
  if (cause instanceof SqlServerNullConstraintViolationError) return 'conflict';
  if (cause instanceof SqlServerError && typeRefusals.has(cause.number))
    return 'type';
  throw cause;
};

// The columns that a table stores, in order, each by the form of its name that
// SQL Server compares, so a field whose name changes only its case finds its
// column.
const columnsByKey = async (
  connection: SqlServerQueryable,
  table: string,
): Promise<ReadonlyMap<string, StoredColumn>> =>
  new Map(
    (await storedColumns(connection, table)).map((column) => [
      identifiers.key(column.name),
      column,
    ]),
  );

// Loads a stream into its raw table: what each mode shares, the claim of the
// target, the stage of each commit, and the clear. Each mode merges the stage
// into the table in its own way. Each row is told apart by _elt_row, its
// identity number, the clustered key of the table (ADR 0003).
export abstract class SqlServerWriter extends Writer<'sqlserver'> {
  readonly configuration: CopyConfiguration;
  readonly table: SqlServerTable;
  // The columns whose values the key hash of a row hashes, in this order;
  // none for a table with no key.
  abstract readonly keys: readonly SqlServerColumn[];
  protected readonly history: TargetHistory;
  readonly #database: SqlServerDatabase;
  readonly #retention: Temporal.Duration;
  readonly #descriptions: TargetDescriptions;
  readonly #view: TargetReaderView;

  constructor(
    configuration: CopyConfiguration,
    database: SqlServerDatabase,
    table: SqlServerTable,
    retention: Temporal.Duration,
  ) {
    super(configuration.stream);
    this.configuration = configuration;
    this.table = table;
    this.#database = database;
    this.#retention = retention;
    this.history = new TargetHistory(this.qualifiedName);
    const description = describeTarget(configuration, table.columns);
    const { missing } = description;
    if (missing.length > 0)
      throw new TypeError(
        `Reader view ${marts}.${table.name} needs JSON Schema descriptions for ${missing.join(', ')} of stream ${this.stream.name}`,
      );
    this.#descriptions = new TargetDescriptions(description.table, {
      ...description.columns,
      committed_in: `Number of the commit that last wrote this row: the row of ${warehouse}._elt_commits with this number tells when, and in which load.`,
    });
    this.#view = new TargetReaderView(
      table.name,
      this.qualifiedName,
      this.history.qualifiedName,
      shownColumns(table),
      new TargetDescriptions(description.table, description.columns),
    );
  }

  get qualifiedName(): string {
    return inWarehouse(this.table.raw);
  }

  get #hash(): string {
    return hash('sha256', this.qualifiedName).slice(0, 40);
  }

  // A reload's hidden target, beside the target and invisible to readers.
  get #hidden(): string {
    return inWarehouse(this.#hiddenName);
  }

  get #hiddenName(): string {
    return `_elt_next_${this.#hash}`;
  }

  // The name that the target takes in the swap of a reload, before it goes.
  get #replacedName(): string {
    return `_elt_replaced_${this.#hash}`;
  }

  // Each column of the target, with the shape that _elt_shapes keeps of it.
  get #shapes(): Pick<StoredColumnShape, 'name' | 'shape'>[] {
    return this.table.columns.map(({ name, type }) => ({
      name,
      shape: type instanceof FieldShape ? type.spelling : null,
    }));
  }

  // The key hash of a table with a key, as its only element: a key column of
  // nvarchar(max) cannot be an index key, and its collation would take two
  // keys that differ in case for one (ADR 0004).
  get #keyHashes(): readonly string[] {
    return this.keys.length > 0 ? [keyHash] : [];
  }

  // The unique index on the key hash, named after the table, its key and the
  // types of the key, so a table whose stored hashes are of another key, or
  // of key values of another type, no longer fits, and no evolve takes it.
  get #keyIndex(): string | null {
    return this.keys.length > 0
      ? `_elt_key_${hash('sha256', JSON.stringify([this.table.raw, this.keys.map(({ name, storageType }) => [name, storageType])])).slice(0, 40)}`
      : null;
  }

  // Refuses, before anything is read, stored rows the load cannot keep.
  protected async inspect(_connection: SqlServerQueryable): Promise<void> {}

  // Moves the stage into into, the table or the hidden target of a reload, as
  // one commit, numbered in written, and gives whether it changed a row.
  // history keeps the rows of the table that the merge replaces or removes;
  // it is null for a hidden target, whose rows no reader saw.
  protected abstract merge(
    connection: SqlServerQueryable,
    stage: string,
    written: Written,
    into: string,
    history: TargetHistory | null,
  ): Promise<boolean>;

  // An overwrite replaces the rows of the target at the first commit of its
  // run.
  protected get replaces(): boolean {
    return false;
  }

  // Which rows of the stage a commit that replaces the target keeps, as a
  // condition on them.
  protected kept(_stage: string): string {
    return `${op} = 'R'`;
  }

  // The ids of the rows of left that no row of right matches, as multisets:
  // the k-th copy of some values on one side matches the k-th copy of the
  // same values on the other, so no key is needed.
  #unmatched(left: Side, right: Side): string {
    const numbered = ({ table, id, rows }: Side) =>
      `SELECT ${id} AS [_elt_id], ${version} AS [_elt_hash], ROW_NUMBER() OVER (PARTITION BY ${version} ORDER BY ${id}) AS [_elt_copy] FROM ${table}${rows === undefined ? '' : ` WHERE ${rows}`}`;
    return `SELECT [_elt_mine].[_elt_id] FROM (${numbered(left)}) AS [_elt_mine] LEFT JOIN (${numbered(right)}) AS [_elt_theirs] ON [_elt_theirs].[_elt_hash] = [_elt_mine].[_elt_hash] AND [_elt_theirs].[_elt_copy] = [_elt_mine].[_elt_copy] WHERE [_elt_theirs].[_elt_id] IS NULL`;
  }

  // Replaces the rows of the target with the records that the stage keeps,
  // by difference: the history keeps each row of the target that no record
  // matches, and the row goes; a row with a match stays as it is, with its
  // commit and its loaded_at; and each record that no row matches enters
  // with this commit. What stays matches records, so it fits the index of
  // the key hash, which the records that enter then fit too. Gives whether it
  // changed a row.
  async #replace(
    connection: SqlServerQueryable,
    stage: string,
    written: Written,
  ): Promise<boolean> {
    const target = { table: this.qualifiedName, id: rowNumber };
    const staged = { table: stage, id: seq, rows: this.kept(stage) };
    const removed = await this.history.remove(
      connection,
      written.committedIn,
      this.qualifiedName,
      `${rowNumber} IN (${this.#unmatched(target, staged)})`,
      {},
    );
    const [entered] = await connection.query(
      `INSERT INTO ${this.qualifiedName} (${this.written.join(', ')})
       SELECT ${this.staged('[_elt_new]').join(', ')} FROM ${stage} AS [_elt_new] WHERE [_elt_new].${seq} IN (${this.#unmatched(staged, target)}) ORDER BY [_elt_new].${seq};
       SELECT @@ROWCOUNT AS [rows];`,
      writtenParameters(written),
    );
    return removed || entered?.rows !== 0;
  }

  protected encode(record: unknown): EncodedValue[] {
    return this.table.columns.map((column) => column.encode(record));
  }

  // The stage row of a deletion. Only a load that identifies rows by key can
  // remove one.
  protected deletionRow(_operation: DeleteOperation): EncodedValue[] {
    throw new TypeError('Only deduplicating loads can apply deletions');
  }

  // What a commit writes into each row: its values, when its load began, its
  // number, and its hashes.
  protected get written(): string[] {
    return [
      ...this.table.columns.map((column) => column.quotedName),
      '[loaded_at]',
      '[committed_in]',
      version,
      ...this.#keyHashes,
    ];
  }

  // The value of each column of written, from the row of the stage that alias
  // names.
  protected staged(alias: string): string[] {
    return [
      ...this.table.columns.map((column) => `${alias}.${column.quotedName}`),
      'CAST(@loaded AS datetimeoffset(3))',
      'CAST(@committed AS bigint)',
      `${alias}.${version}`,
      ...this.#keyHashes.map((column) => `${alias}.${column}`),
    ];
  }

  // A table named name with the target's columns, clustered on its row
  // number.
  #tableSQL(name: string): string {
    if (this.table.columns.length === 0)
      throw new TypeError('Resolve inferred columns before creating a table');
    return `${name} (${rowNumber} bigint IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED, ${[
      ...this.table.columns.map((column) => column.definition),
      '[loaded_at] datetimeoffset(3) NOT NULL',
      '[committed_in] bigint NOT NULL',
      `${version} binary(32) NULL`,
      ...this.#keyHashes.map((column) => `${column} binary(32) NOT NULL`),
    ].join(', ')})`;
  }

  // The owner lives beside the table it guards. A dropped table releases it,
  // since nothing it held remains.
  async #refuse(connection: SqlServerQueryable, writer: string): Promise<void> {
    const [row] = await connection.query(
      `SELECT [writer] FROM ${writersTable} WHERE [target] = @target AND OBJECT_ID(QUOTENAME(@schema) + N'.' + QUOTENAME([target]), N'U') IS NOT NULL`,
      { target: this.table.raw, schema: warehouse },
    );
    if (row !== undefined && row.writer !== writer)
      throw new TargetOwnedError(this.table.name, String(row.writer), writer);
  }

  // Records the owner with the target's first commit, in its transaction.
  // Prepare refused an owner it found, but another writer that prepared at
  // the same time can have committed since: its owner refuses this commit,
  // which then leaves neither its rows nor its checkpoint. Each read seeks the
  // primary key and keeps its lock until the commit ends (ADR 0024). The owner
  // of a target that exists is read with a shared lock: it holds a clear that
  // would release the owner, and waits for no commit of another target. Only a
  // target with no owner takes the update lock on the range of its key, so the
  // second of two commits that would both insert the owner waits for the first
  // and then finds its owner. Two commits of one writer share the lock on the
  // owner, so the application lock of the target then lets one first commit at
  // a time touch its rows: two loads of one copy at once would else each
  // replace the rows that it read, and leave the rows of both.
  async #own(connection: SqlServerQueryable, writer: string): Promise<void> {
    const [row] = await connection.query(
      `DECLARE @owner nvarchar(max);
       IF OBJECT_ID(@table, N'U') IS NOT NULL
         SELECT @owner = [writer] FROM ${writersTable} WITH (REPEATABLEREAD, ROWLOCK, FORCESEEK) WHERE [target] = @target;
       IF @owner IS NULL
       BEGIN
         SELECT @owner = [writer] FROM ${writersTable} WITH (UPDLOCK, HOLDLOCK, ROWLOCK, FORCESEEK) WHERE [target] = @target;
         IF @owner IS NULL
         BEGIN
           INSERT INTO ${writersTable} ([target], [writer]) VALUES (@target, @writer);
           SET @owner = @writer;
         END
         ELSE IF OBJECT_ID(@table, N'U') IS NULL
         BEGIN
           UPDATE ${writersTable} SET [writer] = @writer WHERE [target] = @target;
           SET @owner = @writer;
         END
       END;
       SELECT @owner AS [writer];`,
      { table: this.qualifiedName, target: this.table.raw, writer },
    );
    if (row?.writer !== writer)
      throw new TargetOwnedError(this.table.name, String(row?.writer), writer);
    await takeLock(
      connection,
      `${writersTable}:${identifiers.key(this.table.raw)}`,
    );
  }

  // The owner of the target, as a clear reads it before it touches a row of
  // the target. Until the transaction ends no commit reads or records an owner
  // of the target (ADR 0024): the lock on the row of the owner waits for each
  // open commit that read it, and an absent owner is locked as the range where
  // its row would be, in the mode that lets a commit read the owner next to it.
  async #holdOwner(
    connection: SqlServerQueryable,
  ): Promise<string | undefined> {
    const [row] = await connection.query(
      `DECLARE @owner nvarchar(max);
       SELECT @owner = [writer] FROM ${writersTable} WITH (UPDLOCK, HOLDLOCK, ROWLOCK, FORCESEEK) WHERE [target] = @target;
       UPDATE ${writersTable} SET [writer] = [writer] WHERE [target] = @target;
       SELECT @owner AS [writer];`,
      { target: this.table.raw },
    );
    return typeof row?.writer === 'string' ? row.writer : undefined;
  }

  // The target as its first commit makes it: its owner, the table, its
  // shapes, its history and its descriptions, and the reader view.
  async #create(connection: SqlServerQueryable, writer: string): Promise<void> {
    await this.#own(connection, writer);
    await connection.query(
      `IF OBJECT_ID(@table, N'U') IS NULL
       BEGIN
         CREATE TABLE ${this.#tableSQL(this.qualifiedName)};
         ${this.#keyIndex === null ? '' : `CREATE UNIQUE INDEX ${quote(this.#keyIndex)} ON ${this.qualifiedName} (${keyHash});`}
       END`,
      { table: this.qualifiedName },
    );
    await recordShapes(connection, this.table.raw, this.#shapes);
    await this.history.create(connection, this.qualifiedName);
    await this.#descriptions.write(
      connection,
      'TABLE',
      warehouse,
      this.table.raw,
    );
    await this.#view.describe(connection);
  }

  // The rows of any of the partitions, as a condition over the columns of a
  // table of the target's shape, with one JSON parameter for each partition.
  // Text compares by its code points, as the source tells its partitions
  // apart, not in the collation of the database, which takes two values that
  // differ only in case for one. unnamed selects the rows that leave out a
  // column of a partition, such as a staged deletion whose key does not name
  // it.
  #within(partitions: readonly Partition[]): Within {
    const parameters: Record<string, string> = {};
    const named = new Set<SqlServerColumn>();
    const each = partitions.map((partition, index) => {
      const columns = Object.keys(partition).map((field) => {
        const column = this.table.columns.find(
          (column) => column.field === field,
        );
        if (column === undefined)
          throw new TypeError(
            `Resetting a partition requires destination column ${field}`,
          );
        named.add(column);
        return column;
      });
      const parameter = `partition${index}`;
      // One row, as OPENJSON reads the rows of a batch.
      parameters[parameter] = JSON.stringify([
        columns.map((column) => column.encode(partition)),
      ]);
      return columns
        .map((column, at) => {
          const binary = column.storageType.startsWith('nvarchar')
            ? ' COLLATE Latin1_General_100_BIN2'
            : '';
          return `${column.quotedName}${binary} = (SELECT ${column.stored('j.[v]')} FROM OPENJSON(@${parameter}) WITH ([v] ${column.batchType} '$[${at}]') AS j)${binary}`;
        })
        .join(' AND ');
    });
    return {
      rows:
        each.length === 0
          ? '1 = 0'
          : each.map((condition) => `(${condition})`).join(' OR '),
      unnamed: [...named]
        .map((column) => `${column.quotedName} IS NULL`)
        .join(' OR '),
      parameters,
    };
  }

  // The partitions that an open reload of the target reloads, in the
  // writer's own table beside it, written in the commit that opens or
  // continues the reload, so a run that resumes the reload continues it. A
  // reload of the whole stream has no row.
  async #reloading(connection: SqlServerQueryable): Promise<Reloads> {
    const [row] = await connection.query(
      `SELECT [partitions] FROM ${reloadsTable} WHERE [target] = @target`,
      { target: this.table.raw },
    );
    return row === undefined
      ? wholeStream
      : new SomePartitions(
          readPartitions(this.stream, JSON.parse(String(row.partitions))),
        );
  }

  async #reload(
    connection: SqlServerQueryable,
    reloads: Reloads,
  ): Promise<void> {
    if (!(reloads instanceof SomePartitions)) {
      await this.#reloaded(connection);
      return;
    }
    await connection.query(
      `UPDATE ${reloadsTable} SET [partitions] = @partitions WHERE [target] = @target;
       IF @@ROWCOUNT = 0 INSERT INTO ${reloadsTable} ([target], [partitions]) VALUES (@target, @partitions);`,
      {
        target: this.table.raw,
        partitions: JSON.stringify(reloads.partitions),
      },
    );
  }

  async #reloaded(connection: SqlServerQueryable): Promise<void> {
    await connection.query(
      `DELETE FROM ${reloadsTable} WHERE [target] = @target`,
      { target: this.table.raw },
    );
  }

  async #dropHidden(connection: SqlServerQueryable): Promise<void> {
    await connection.query(`DROP TABLE IF EXISTS ${this.#hidden}`, {});
    await forgetShapes(connection, this.#hiddenName);
  }

  // The hidden target of a new reload, with the target's columns and the
  // index of its key hash, which a deduplicating merge fills it by.
  async #createHidden(connection: SqlServerQueryable): Promise<void> {
    await this.#dropHidden(connection);
    await connection.query(
      `CREATE TABLE ${this.#tableSQL(this.#hidden)};
       ${this.#keyIndex === null ? '' : `CREATE UNIQUE INDEX ${quote(this.#keyIndex)} ON ${this.#hidden} (${keyHash});`}`,
      {},
    );
    await recordShapes(connection, this.#hiddenName, this.#shapes);
  }

  // Gives a completed reload's rows to a target that still has the stream's
  // shape, in place and by difference: the history keeps each row of the
  // target, or of the rows of it that scope selects, that no row of the
  // hidden target matches, and the row goes; a row with a match stays, with
  // its commit and its loaded_at, and the target keeps its grants and the
  // views over it. Each row of the hidden target that no row matches enters
  // with this commit, and the loaded_at of the load that wrote it. Gives
  // whether it changed a row.
  async #reloadInPlace(
    connection: SqlServerQueryable,
    committedIn: number,
    scope: Within | null,
  ): Promise<boolean> {
    const parameters = scope?.parameters ?? {};
    const target: Side = {
      table: this.qualifiedName,
      id: rowNumber,
      ...(scope === null ? {} : { rows: scope.rows }),
    };
    const reloaded: Side = { table: this.#hidden, id: rowNumber };
    const removed = await this.history.remove(
      connection,
      committedIn,
      this.qualifiedName,
      `${rowNumber} IN (${this.#unmatched(target, reloaded)})`,
      parameters,
    );
    const [entered] = await connection.query(
      `INSERT INTO ${this.qualifiedName} (${this.written.join(', ')})
       SELECT ${[...this.table.columns.map((column) => column.quotedName), '[loaded_at]', 'CAST(@committed AS bigint)', version, ...this.#keyHashes].join(', ')}
       FROM ${this.#hidden} WHERE ${rowNumber} IN (${this.#unmatched(reloaded, target)}) ORDER BY ${rowNumber};
       SELECT @@ROWCOUNT AS [rows];`,
      { ...parameters, committed: String(committedIn) },
    );
    await this.#dropHidden(connection);
    return removed || entered?.rows !== 0;
  }

  // The permissions of the target, and of each of its columns that the
  // stream still has, as the statements that give them to the table that
  // takes its place.
  async #grants(connection: SqlServerQueryable): Promise<string[]> {
    const names = new Set(
      this.table.columns.map(({ name }) => identifiers.key(name)),
    );
    const rows = await connection.query(
      `SELECT p.[state_desc], p.[permission_name], USER_NAME(p.[grantee_principal_id]) AS [grantee], COL_NAME(p.[major_id], p.[minor_id]) AS [column]
       FROM sys.database_permissions AS p WHERE p.[class] = 1 AND p.[major_id] = OBJECT_ID(@table)`,
      { table: this.qualifiedName },
    );
    return rows.flatMap(({ state_desc, permission_name, grantee, column }) => {
      // COL_NAME gives NULL for a permission on the whole table.
      const on =
        this.qualifiedName +
        (typeof column === 'string' ? ` (${quote(column)})` : '');
      if (typeof column === 'string' && !names.has(identifiers.key(column)))
        return [];
      const state = String(state_desc);
      return [
        state === 'GRANT_WITH_GRANT_OPTION'
          ? `GRANT ${String(permission_name)} ON ${on} TO ${quote(String(grantee))} WITH GRANT OPTION`
          : `${state} ${String(permission_name)} ON ${on} TO ${quote(String(grantee))}`,
      ];
    });
  }

  // Swaps a completed reload's hidden target in, when the target no longer
  // has the stream's shape, so readers of the stored table wait only for the
  // swap, not the reload. A reader that holds it past the timeout fails the
  // copy until the next run. Its rows are new to readers at this commit, and
  // the history keeps every row of the target it replaces, unless the change
  // retypes a column that the history keeps: each position before it then
  // expires. The table takes the target's permissions, the reader view is
  // defined again over the new columns, and the
  // views over the table, its history or its reader view refresh (ADR 0006).
  async #swap(
    transaction: SqlServerQueryable,
    committedIn: number,
  ): Promise<void> {
    const connection = waitingAtMost(swapTimeout, transaction);
    await connection.query(
      `UPDATE ${this.#hidden} SET [committed_in] = CAST(@committed AS bigint)`,
      { committed: String(committedIn) },
    );
    const relations = [
      this.qualifiedName,
      this.history.qualifiedName,
      this.#view.qualifiedName,
    ];
    await refreshDependents(
      connection,
      {
        roots: relations,
        views: [this.#view.qualifiedName],
        changed: this.qualifiedName,
      },
      async () => {
        const [target] = await connection.query(
          `SELECT IIF(OBJECT_ID(@table, N'U') IS NULL, 0, 1) AS [made]`,
          { table: this.qualifiedName },
        );
        const replacing = target?.made === 1;
        const grants = replacing ? await this.#grants(connection) : [];
        if (replacing) {
          await this.history.keep(
            connection,
            committedIn,
            this.qualifiedName,
            `SELECT * FROM ${this.qualifiedName}`,
            {},
          );
          if (
            (await this.history.follow(connection, this.#hidden)) === 'retyped'
          )
            await expireBefore(connection, committedIn, 'type');
          await connection.query('EXEC sp_rename @table, @replaced', {
            table: this.qualifiedName,
            replaced: this.#replacedName,
          });
        }
        await connection.query('EXEC sp_rename @hidden, @raw', {
          hidden: this.#hidden,
          raw: this.table.raw,
        });
        if (replacing)
          await connection.query(
            `DROP TABLE ${inWarehouse(this.#replacedName)}`,
            {},
          );
        await forgetShapes(connection, this.#hiddenName);
        await recordShapes(connection, this.table.raw, this.#shapes);
        for (const grant of grants) await connection.query(grant, {});
        await this.history.create(connection, this.qualifiedName);
        await this.#descriptions.write(
          connection,
          'TABLE',
          warehouse,
          this.table.raw,
        );
        await this.#view.replace(connection);
      },
    );
  }

  // Refuses a conversion of a stored column from its type from to the type
  // of column that would change a stored value, such as 1.5 in a float to
  // the bigint 2, before the ALTER: each value that is not null must convert
  // back to itself, as elt-postgresql checks. A conversion from text is the
  // parse that the load applies to each value of the new type, so it is
  // trusted, and a value that it cannot parse fails the ALTER.
  async #refuseInexactCast(
    connection: SqlServerQueryable,
    column: SqlServerColumn,
    from: string,
  ): Promise<void> {
    if (from === 'nvarchar(max)') return;
    const { quotedName: name, storageType: to } = column;
    const back = `TRY_CAST(TRY_CAST(${name} AS ${to}) AS ${from})`;
    let changes: readonly unknown[];
    try {
      changes = await connection.query(
        `SELECT TOP (1) 1 AS [changed] FROM ${this.qualifiedName} WHERE ${name} IS NOT NULL AND (${back} IS NULL OR ${back} <> ${name})`,
        {},
      );
    } catch (cause) {
      throw new StoredRowsRefusedError(
        this.qualifiedName,
        this.stream.name,
        refusalOf(cause),
        new TypeError(
          `column ${name} does not convert to ${to}: ${errorMessage(cause)}`,
          { cause },
        ),
      );
    }
    if (changes.length > 0)
      throw new StoredRowsRefusedError(
        this.qualifiedName,
        this.stream.name,
        'type',
        new TypeError(
          `column ${name} holds a value that a conversion to ${to} would change`,
        ),
      );
  }

  async #holdsValue(
    connection: SqlServerQueryable,
    column: SqlServerColumn,
  ): Promise<boolean> {
    const held = await connection.query(
      `SELECT TOP (1) 1 AS [held] FROM ${this.qualifiedName} WHERE ${column.quotedName} IS NOT NULL`,
      {},
    );
    return held.length > 0;
  }

  // Makes a column again, empty, with its permissions. It has nothing to
  // convert, and SQL Server alters no column between some types, such as text
  // and bytes, even in a table that a clear emptied.
  async #remake(
    connection: SqlServerQueryable,
    column: SqlServerColumn,
  ): Promise<void> {
    const grants = await this.#grants(connection);
    await this.#dropChecks(connection, column.name);
    await connection.query(
      `ALTER TABLE ${this.qualifiedName} DROP COLUMN ${column.quotedName}`,
      {},
    );
    await connection.query(
      `ALTER TABLE ${this.qualifiedName} ADD ${column.definition}`,
      {},
    );
    for (const grant of grants) await connection.query(grant, {});
  }

  // Drops the CHECK that the destination gives a nested column, which stops a
  // DROP of the column. SQL Server names it, so it is found by the definition
  // that SQL Server stores for it. A CHECK of the host stays and stops the
  // DROP with its own error (5074), as elt-postgresql keeps it.
  async #dropChecks(
    connection: SqlServerQueryable,
    column: string,
  ): Promise<void> {
    const checks = await connection.query(
      `SELECT k.[name] FROM sys.check_constraints AS k JOIN sys.columns AS c ON c.[object_id] = k.[parent_object_id] AND c.[column_id] = k.[parent_column_id]
       WHERE k.[parent_object_id] = OBJECT_ID(@table) AND c.[name] = @column AND k.[is_system_named] = 1
         AND k.[definition] IN (CONCAT(N'(isjson(', QUOTENAME(c.[name]), N',ARRAY)=(1))'), CONCAT(N'(isjson(', QUOTENAME(c.[name]), N',OBJECT)=(1))'))`,
      { table: this.qualifiedName, column },
    );
    for (const { name } of checks)
      await connection.query(
        `ALTER TABLE ${this.qualifiedName} DROP CONSTRAINT ${quote(String(name))}`,
        {},
      );
  }

  // Brings a stored table that the stream no longer fits to its shape in
  // place, keeping every row, as elt-postgresql does: a column that the
  // stream adds enters nullable, one that the stream no longer has stays with
  // its values, nullable, and only the reader view loses it, and a changed
  // type converts with ALTER COLUMN, after the check that the conversion keeps
  // each value. A column that holds a value changes to, from or between nested
  // shapes only by a load from the upstream: no stored value is read to see
  // whether it fits. A column that the stream has again shows its values
  // again, or is made again empty when its type or shape is another: they are
  // not of the stream's field, so nothing converts and nothing is refused. The
  // change is one commit of its own, which waits for readers at most
  // swapTimeout, as a swap does: a reader that holds the table fails the copy
  // until the next run, and the transaction leaves the table as it was. A row
  // with a value in a column that the change converts or makes again changes
  // or loses the value, so it is a new version, and its row hash becomes NULL,
  // which matches no record until a commit writes the row again. The history
  // keeps the row as it was and follows the new shape, unless a change of type
  // is not a widening or a nested column changes its shape: the history then
  // keeps no row, and each position before the commit expires. A column that
  // the change adds is NULL in each row, which a row hash does not count. A
  // commit that kept no row and expired no position takes back its commit row.
  // The key hashes cannot be made again from the stored rows, so a table whose
  // key index is of another key refuses its stored rows' type. A refusal fails
  // the copy, unless afterRefusal reloads the stream from its upstream
  // instead, into a hidden target that complete() swaps in (ADR 0052).
  async #evolve(
    load: SqlServerLoad,
    stage: string,
  ): Promise<'load' | 'reload'> {
    try {
      await this.#change(load, stage);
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

  // The change of #evolve, which fails with a StoredRowsRefusedError when the
  // stored rows do not fit it.
  async #change(load: SqlServerLoad, stage: string): Promise<void> {
    const connection = load.dataSource;
    const keyIndex = this.#keyIndex;
    const table = this.qualifiedName;
    const [hashes] =
      keyIndex === null
        ? await connection.query(
            `SELECT IIF(COL_LENGTH(@table, N'_elt_key_hash') IS NULL, 1, 0) AS [fit]`,
            { table },
          )
        : await connection.query(
            'SELECT IIF(EXISTS (SELECT 1 FROM sys.indexes WHERE [object_id] = OBJECT_ID(@table) AND [name] = @index), 1, 0) AS [fit]',
            { table, index: keyIndex },
          );
    if (hashes?.fit !== 1)
      throw new StoredRowsRefusedError(
        table,
        this.stream.name,
        'type',
        new TypeError(
          'its stored key hashes are of another key or of key values of another type',
        ),
      );
    await load.commit(async (transaction, committedIn) => {
      const connection = waitingAtMost(swapTimeout, transaction);
      const evolution = await this.#evolution(connection, stage);
      const changed = evolution.columns
        .filter(
          ({ retyped, returning, difference }) =>
            retyped || (returning && difference !== undefined),
        )
        .map(({ column }) => `${column.quotedName} IS NOT NULL`)
        .join(' OR ');
      const replaced =
        changed !== '' &&
        (await this.history.keep(
          connection,
          committedIn,
          this.qualifiedName,
          `UPDATE ${this.qualifiedName} SET [committed_in] = CAST(@committed AS bigint), [loaded_at] = CAST(@loaded AS datetimeoffset(3)), ${version} = NULL OUTPUT deleted.* WHERE ${changed}`,
          writtenParameters({ loadedAt: load.loadedAt, committedIn }),
        ));
      let retyped = false;
      const isRetyped = () => retyped;
      // refreshDependents fails with a TypeError that names a view that
      // stops the change or no longer fits it, which refusalOf throws as it
      // is.
      try {
        await refreshDependents(
          connection,
          {
            roots: [
              this.qualifiedName,
              this.history.qualifiedName,
              this.#view.qualifiedName,
            ],
            views: [this.#view.qualifiedName],
            changed: this.qualifiedName,
          },
          async () => {
            await this.#alter(connection, evolution);
            retyped =
              (await this.history.follow(connection, this.qualifiedName)) ===
              'retyped';
            if (retyped) await expireBefore(connection, committedIn, 'type');
            await this.history.create(connection, this.qualifiedName);
            await this.#descriptions.write(
              connection,
              'TABLE',
              warehouse,
              this.table.raw,
            );
            await this.#view.replace(connection);
          },
        );
      } catch (cause) {
        throw new StoredRowsRefusedError(
          table,
          this.stream.name,
          refusalOf(cause),
          cause,
        );
      }
      if (!replaced && !isRetyped())
        await forgetCommit(connection, committedIn);
    });
  }

  // How the target compares with the stream, whose types the stage spells,
  // read before the reader view, which tells a column that comes back, is
  // defined again.
  async #evolution(
    connection: SqlServerQueryable,
    stage: string,
  ): Promise<Evolution> {
    const stored = await columnsByKey(connection, this.qualifiedName);
    const staged = await columnsByKey(connection, stage);
    const { kept, returning } = keptColumns(
      this.table.columns,
      stored.values(),
      await this.#view.shown(connection),
      identifiers,
    );
    const reshaped = changedShapes(
      this.table.columns,
      stored.values(),
      identifiers,
    );
    return {
      columns: this.table.columns.map((column) => {
        const key = identifiers.key(column.name);
        const existing = stored.get(key);
        return {
          column,
          existing,
          retyped:
            existing !== undefined && existing.type !== staged.get(key)?.type,
          difference: reshaped.get(column.name),
          returning: returning.has(column.name),
        };
      }),
      kept: [...stored.values()].filter(({ name }) => kept.includes(name)),
    };
  }

  // The ALTER statements of #evolve, and the new shapes.
  async #alter(
    connection: SqlServerQueryable,
    evolution: Evolution,
  ): Promise<void> {
    const alter = (statement: string) =>
      connection.query(`ALTER TABLE ${this.qualifiedName} ${statement}`, {});
    for (const {
      column,
      existing,
      retyped,
      difference,
      returning,
    } of evolution.columns) {
      if (existing === undefined) {
        await alter(`ADD ${column.definition}`);
        continue;
      }
      if (
        !retyped &&
        difference === undefined &&
        existing.required === column.isPrimaryKey
      )
        continue;
      if (
        (retyped || difference !== undefined) &&
        (returning || !(await this.#holdsValue(connection, column)))
      ) {
        // Under its stored name, which the history has too: a name that
        // differs only in case would enter the history as a second column.
        await this.#remake(connection, column.named(existing.name));
        continue;
      }
      if (difference !== undefined)
        throw new StoredRowsRefusedError(
          this.qualifiedName,
          this.stream.name,
          'type',
          new TypeError(difference),
        );
      if (retyped)
        await this.#refuseInexactCast(connection, column, existing.type);
      await alter(
        `ALTER COLUMN ${column.quotedName} ${column.storageType} ${column.isPrimaryKey ? 'NOT NULL' : 'NULL'}`,
      );
    }
    for (const { name, type, required } of evolution.kept)
      if (required) await alter(`ALTER COLUMN ${quote(name)} ${type} NULL`);
    await recordShapes(connection, this.table.raw, [
      ...this.#shapes,
      ...evolution.kept,
    ]);
  }

  // The field's values in each of the tables, a qualified name each: while
  // a reload is open, the rows of the target and of its hidden target both
  // still name files, and a row of the history keeps its file for a reading
  // as of a position before the commit that replaced it.
  #values(
    connection: SqlServerQueryable,
    tables: () => readonly string[],
  ): FieldValues {
    const { table } = this;
    return async function* (field) {
      const column = table.columns.find((column) => column.field === field);
      if (column === undefined)
        throw new TypeError(`Unknown target field: ${field}`);
      for (const name of tables()) {
        const stored = await columnsByKey(connection, name);
        if (!stored.has(identifiers.key(column.name))) continue;
        for (const row of await connection.query(
          `SELECT ${column.quotedName} AS [value] FROM ${name}`,
          {},
        ))
          yield row.value;
      }
    };
  }

  // A clear of a stored table is a load of one commit of its connection. It
  // empties the table, not drops it, so the views built on it keep working,
  // and it forgets the rows it removes: each position before it expires. It
  // does so in the transaction that resets the copy's checkpoint (elt ADR
  // 0054), and takes its locks in the order of a commit of a load: its number,
  // the owner of the target, then the rows (ADR 0024). A table that is gone
  // releases its owner, as in #refuse.
  override async clear(
    { writer, clock, connection: connector, reset }: Clearing<'sqlserver'>,
    committed?: (values: FieldValues) => Promise<void>,
  ): Promise<void> {
    await using dataSource = this.#database.dataSource();
    const mark = await databaseCopy(dataSource);
    await declaration.check(dataSource);
    await giveEpoch(dataSource, mark);
    await reset(async ({ queryable: connection }) => {
      const committedIn = await commitOnce(
        connection,
        connector,
        new Date(clock.Date.now()),
        this.#retention,
      );
      const owner = await this.#holdOwner(connection);
      const [table] = await connection.query(
        `SELECT IIF(OBJECT_ID(@table, N'U') IS NULL, 0, 1) AS [made]`,
        { table: this.qualifiedName },
      );
      if (table?.made === 1) {
        if (owner !== undefined && owner !== writer)
          throw new TargetOwnedError(this.table.name, owner, writer);
        await connection.query(`DELETE FROM ${this.qualifiedName}`, {});
        await expireBefore(connection, committedIn, 'clear');
        await this.history.expire(connection);
      } else await forgetCommit(connection, committedIn);
      await connection.query(
        `DELETE FROM ${writersTable} WHERE [target] = @target`,
        { target: this.table.raw },
      );
      // Clearing a copy also abandons the reload it left open.
      await this.#dropHidden(connection);
      await this.#reloaded(connection);
    });
    await committed?.(
      this.#values(dataSource, () => [
        this.qualifiedName,
        this.history.qualifiedName,
      ]),
    );
  }

  // One stream's load. Operations wait in a stage table of _warehouse named
  // after the load and the target, so no other load writes it, and a
  // connection that the server ends takes no staged operation with it; the
  // stage goes when the stage is disposed, or when a later load finds its
  // load closed. prepare only refuses and stages, so a run that fails before
  // a commit leaves no rows behind. Each commit is one transaction that merges
  // the stage into the table, or into a reload's hidden target until
  // complete() gives its rows to the table. The first commit also makes the
  // table, or the hidden target of a new reload.
  async prepare(
    load: SqlServerLoad,
    { writer, reloading }: { writer: string; reloading: boolean },
  ): Promise<Stage<'sqlserver'>> {
    const connection = load.dataSource;
    const stage = inWarehouse(`${stagePrefix}${load.id}_${this.#hash}`);
    // The rows of a commit that belong to the partitions a reload reloads.
    const reloadStage = inWarehouse(
      `${reloadStagePrefix}${load.id}_${this.#hash}`,
    );
    const { columns } = this.table;
    const staging = (table: string) =>
      `DROP TABLE IF EXISTS ${table}; CREATE TABLE ${table} (${[
        `${seq} bigint NOT NULL PRIMARY KEY`,
        `${op} char(1) NOT NULL`,
        ...columns.map(
          (column) => `${column.quotedName} ${column.storageType} NULL`,
        ),
        ...[version, ...this.#keyHashes].map(
          (column) => `${column} binary(32) NULL`,
        ),
      ].join(', ')});`;
    await connection.query(`${staging(stage)} ${staging(reloadStage)}`, {});
    // What an open reload reloads; the whole stream until a RESET of a
    // partition opens one.
    let reloads: Reloads = wholeStream;
    const compared = { stage, keyIndex: this.#keyIndex };
    const fit = async (inside: SqlServerQueryable) =>
      targetFit(
        inside,
        this.table,
        { ...compared, table: this.qualifiedName },
        await this.#view.shown(inside),
      );
    let mode: ReloadMode = await connection.transaction(async (connection) => {
      await this.#refuse(connection, writer);
      const decided = reloadMode({
        reloading,
        destinationSyncMode: this.configuration.destinationSyncMode,
        target: await fit(connection),
        hidden: await hiddenFit(connection, this.table, {
          ...compared,
          table: this.#hidden,
        }),
      });
      // A hidden target no reload continues is a leftover readers never saw.
      if (decided === 'continue') reloads = await this.#reloading(connection);
      else {
        await this.#dropHidden(connection);
        await this.#reloaded(connection);
      }
      await this.#view.refuse(connection);
      if (decided === 'load' && !this.replaces) await this.inspect(connection);
      return decided;
    });
    if (mode === 'evolve') {
      mode = await this.#evolve(load, stage);
      if (mode === 'load')
        await connection.transaction((inside) => this.inspect(inside));
    }
    const fresh = mode === 'create' || mode === 'reload';
    // The reload as the last commit left it, which a discard goes back to.
    let committed: { readonly mode: ReloadMode; readonly reloads: Reloads } = {
      mode,
      reloads,
    };
    const open = () => mode === 'reload' || mode === 'continue';
    const into = () => (open() ? this.#hidden : this.qualifiedName);
    // The tables whose rows name files: the target, its history, and the
    // hidden target of an open reload.
    const tables = () => [
      ...(open() ? [this.qualifiedName, this.#hidden] : [this.qualifiedName]),
      this.history.qualifiedName,
    ];
    // Each staged row as JSON: its place in the stream, its operation, its
    // values, and the hashes, as hex, which the stage keeps as binary(32).
    const hashes = [version, ...this.#keyHashes];
    const insert = `INSERT INTO ${stage} (${[seq, op, ...columns.map((column) => column.quotedName), ...hashes].join(', ')})
      SELECT ${['j.[s]', 'j.[o]', ...columns.map((column, index) => column.stored(`j.[v${index}]`)), ...hashes.map((_, index) => `CONVERT(binary(32), j.[h${index}], 2)`)].join(', ')}
      FROM OPENJSON(@batch) WITH (${[
        `[s] bigint '$[0]'`,
        `[o] char(1) '$[1]'`,
        ...columns.map(
          (column, index) =>
            `[v${index}] ${column.batchType} '$[${index + 2}]'`,
        ),
        ...hashes.map(
          (_, index) =>
            `[h${index}] char(64) '$[${columns.length + 2 + index}]'`,
        ),
      ].join(', ')}) AS j`;
    const keyed = this.keys.map((key) => columns.indexOf(key));
    let pending: string[] = [];
    let pendingBytes = 0;
    let next = 0;
    const flush = async () => {
      if (pending.length === 0) return;
      const rows = pending;
      pending = [];
      pendingBytes = 0;
      await connection.query(insert, { batch: `[${rows.join(',')}]` });
    };
    // Partitions the stage dropped, which the next commit empties in the
    // table it merges into.
    let resets: Partition[] = [];
    const drop = async () => {
      pending = [];
      pendingBytes = 0;
      resets = [];
      await connection.query(`TRUNCATE TABLE ${stage}`, {});
    };
    // Moves the stage into the target, or the hidden target of an open
    // reload, and gives whether a reader sees a row change. The first commit
    // of an overwrite that loads into its target replaces the rows of the
    // target. The rows of the partitions that a reload reloads go to the
    // hidden target, the others to the target; a deletion whose key does not
    // name its partition goes to both, so the reload cannot bring back a row
    // that the source deleted.
    const merge = async (
      connection: SqlServerQueryable,
      written: Written,
      replacing: boolean,
    ) => {
      if (replacing) return this.#replace(connection, stage, written);
      if (!open())
        return this.merge(
          connection,
          stage,
          written,
          this.qualifiedName,
          this.history,
        );
      if (!(reloads instanceof SomePartitions)) {
        await this.merge(connection, stage, written, this.#hidden, null);
        return false;
      }
      const { rows, unnamed, parameters } = this.#within(reloads.partitions);
      await connection.query(
        `INSERT INTO ${reloadStage} SELECT * FROM ${stage} WHERE (${rows}) OR (${op} = 'D' AND (${unnamed}));
         DELETE FROM ${stage} WHERE ${rows};`,
        parameters,
      );
      const changed = await this.merge(
        connection,
        stage,
        written,
        this.qualifiedName,
        this.history,
      );
      await this.merge(connection, reloadStage, written, this.#hidden, null);
      await connection.query(`TRUNCATE TABLE ${reloadStage}`, {});
      return changed;
    };
    // The first commit claims the target: it owns the hidden target of a
    // reload, or makes the table and the reader view, and the made table is a
    // change even with no row; or it finds the table made, which a clear may
    // have released, owns it, and makes a reader view that a host dropped
    // again. A commit of a made target that no reader
    // sees change takes back its commit row.
    const unclaimed = (): Claim => {
      if (open())
        return {
          claim: (connection) => this.#own(connection, writer),
          changedNone: forgetCommit,
          replaces: false,
        };
      if (mode === 'create')
        return {
          claim: (connection) => this.#create(connection, writer),
          changedNone: async () => {},
          replaces: this.replaces,
        };
      return {
        claim: async (connection) => {
          await this.#own(connection, writer);
          await this.#view.describe(connection);
        },
        changedNone: forgetCommit,
        replaces: this.replaces,
      };
    };
    const claimed: Claim = {
      claim: async () => {},
      changedNone: forgetCommit,
      replaces: false,
    };
    let claiming = unclaimed;
    return {
      fresh,
      get reloading() {
        return open();
      },
      values: this.#values(connection, tables),
      apply: async (operation) => {
        if (operation.type === 'RESET') {
          await flush();
          const { partition } = operation;
          if (partition === null) {
            // The whole stream starts over in a new hidden target.
            await drop();
            mode = 'reload';
            reloads = wholeStream;
            return;
          }
          const { rows, parameters } = this.#within([partition]);
          await connection.query(
            `DELETE FROM ${stage} WHERE ${rows}`,
            parameters,
          );
          resets.push(partition);
          // The partition starts over in a hidden target, and readers see its
          // rows as they were until the stream ends. An overwrite replaces
          // the whole target anyway.
          if (this.replaces) return;
          if (mode === 'load') {
            mode = 'reload';
            reloads = new SomePartitions([partition]);
          } else if (open() && reloads instanceof SomePartitions)
            reloads = reloads.with(partition);
          return;
        }
        const row =
          operation.type === 'RECORD'
            ? this.encode(operation.data)
            : this.deletionRow(operation);
        const text = JSON.stringify([
          next++,
          operation.type === 'RECORD' ? 'R' : 'D',
          ...row,
          operation.type === 'RECORD' ? rowHash(columns, row) : null,
          ...this.#keyHashes.map(() =>
            hash('sha256', JSON.stringify(keyed.map((index) => row[index]))),
          ),
        ]);
        const bytes = Buffer.byteLength(text);
        if (pendingBytes + bytes > batchBytes) await flush();
        pending.push(text);
        pendingBytes += bytes;
        if (pending.length >= batchSize || pendingBytes >= batchBytes)
          await flush();
      },
      // Each commit is one transaction, the checkpoint's when one commits
      // with it, on the load's data source.
      commit: async (checkpoint) => {
        await flush();
        const claim = claiming();
        const merged = async (
          connection: SqlServerQueryable,
          committedIn: number,
        ) => {
          // The owner before the hidden target, which a clear drops after it
          // took the owner (ADR 0024).
          await claim.claim(connection);
          if (mode === 'reload') await this.#createHidden(connection);
          if (open()) await this.#reload(connection, reloads);
          // The rows of a hidden target were never shown, so only the target
          // keeps the rows a commit replaces.
          let changed = false;
          for (const partition of resets) {
            const { rows, parameters } = this.#within([partition]);
            if (open())
              await connection.query(
                `DELETE FROM ${into()} WHERE ${rows}`,
                parameters,
              );
            else
              changed =
                (await this.history.remove(
                  connection,
                  committedIn,
                  into(),
                  rows,
                  parameters,
                )) || changed;
          }
          changed =
            (await merge(
              connection,
              { loadedAt: load.loadedAt, committedIn },
              claim.replaces,
            )) || changed;
          await connection.query(`TRUNCATE TABLE ${stage}`, {});
          if (!changed) await claim.changedNone(connection, committedIn);
          await this.history.expire(connection);
        };
        if (checkpoint === undefined) await load.commit(merged);
        else
          await checkpoint(async ({ queryable }) =>
            merged(queryable, await load.number(queryable)),
          );
        claiming = () => claimed;
        // Its first commit made the hidden target, so the reload continues.
        if (mode === 'reload') mode = 'continue';
        committed = { mode, reloads };
        resets = [];
      },
      // The swap is one transaction, the checkpoint's when one commits with
      // it.
      complete: async (checkpoint) => {
        if (!open()) return;
        const swap = async (
          connection: SqlServerQueryable,
          committedIn: number,
        ) => {
          const target = await fit(connection);
          // A reload of partitions keeps the target's shape: a load whose
          // stored target no longer fits refuses it in prepare.
          let changed = true;
          if (reloads instanceof SomePartitions && target === 'fits')
            changed = await this.#reloadInPlace(
              connection,
              committedIn,
              this.#within(reloads.partitions),
            );
          else if (reloads instanceof SomePartitions)
            throw new TypeError(
              `${this.qualifiedName} changed its shape while some of its partitions reloaded; clear the copy to load it again`,
            );
          else if (target === 'fits')
            changed = await this.#reloadInPlace(connection, committedIn, null);
          else await this.#swap(connection, committedIn);
          await this.#reloaded(connection);
          if (!changed) await forgetCommit(connection, committedIn);
          await this.history.expire(connection);
        };
        if (checkpoint === undefined) await load.commit(swap);
        else
          await checkpoint(async ({ queryable }) =>
            swap(queryable, await load.number(queryable)),
          );
        mode = 'load';
        reloads = wholeStream;
        committed = { mode, reloads };
      },
      // A RESET that no commit took is undone with the operations after it:
      // the source's checkpoint does not know it.
      discard: async () => {
        await drop();
        ({ mode, reloads } = committed);
      },
      [Symbol.asyncDispose]: async () => {
        await connection.query(
          `DROP TABLE IF EXISTS ${stage}; DROP TABLE IF EXISTS ${reloadStage}`,
          {},
        );
      },
    };
  }
}

// What the next commit of a stage does: whether it claims its target, and
// whether it replaces the rows of the target.
type Claim = {
  // Runs in the commit's transaction, before it merges.
  readonly claim: (transaction: SqlServerQueryable) => Promise<void>;
  // Runs in it when no reader sees a row change.
  readonly changedNone: (
    transaction: SqlServerQueryable,
    committedIn: number,
  ) => Promise<void>;
  readonly replaces: boolean;
};

// How a stored target compares with the stream: each column that the stream
// declares, and the columns that the target stores and the stream no longer
// has.
type Evolution = {
  readonly columns: readonly {
    readonly column: SqlServerColumn;
    // The column as the target stores it, or undefined when the stream adds it.
    readonly existing: StoredColumn | undefined;
    // Stored with another type.
    readonly retyped: boolean;
    // How the stored shape differs, in a sentence, when it does.
    readonly difference: string | undefined;
    // The stream did not have the column, and has it again.
    readonly returning: boolean;
  }[];
  readonly kept: readonly StoredColumn[];
};

// The rows of some partitions as a condition, the rows that name none of
// their columns, and the parameters of both.
type Within = {
  readonly rows: string;
  readonly unnamed: string;
  readonly parameters: Readonly<Record<string, string>>;
};

// What each row a commit writes keeps: when its load began, and the number of
// the commit.
export type Written = {
  readonly loadedAt: string;
  readonly committedIn: number;
};

// written as the parameters @loaded and @committed of staged.
export const writtenParameters = ({ loadedAt, committedIn }: Written) => ({
  loaded: loadedAt,
  committed: String(committedIn),
});
