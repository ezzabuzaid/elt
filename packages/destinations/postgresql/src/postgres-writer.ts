import { hash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';

import type { Clock } from '@zukhruf/async';
import { quoteIdentifier } from '@zukhruf/sql/postgres';
import postgres from 'postgres';

import {
  type Clearing,
  type CopyConfiguration,
  type DeleteOperation,
  type FieldValues,
  type Partition,
  type ReloadMode,
  type Reloads,
  SomePartitions,
  type Stage,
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

import { postgresSession } from './postgres-checkpoint-session.ts';
import type { EncodedValue, PostgresColumn } from './postgres-column.ts';
import { TargetComments } from './postgres-comments.ts';
import { boundedCursor } from './postgres-cursor.ts';
import { rebindDependents } from './postgres-dependents.ts';
import {
  type StoredColumn,
  fitting,
  hiddenFit,
  shownColumns,
  storedColumns,
  storedFit,
  targetFit,
} from './postgres-fit.ts';
import {
  type FollowedHistory,
  type Following,
  TargetHistory,
  rowHash,
  version,
} from './postgres-history.ts';
import { identifiers } from './postgres-identifiers.ts';
import type { PostgresLoad, Transaction } from './postgres-load.ts';
import { commitOnce, expireBefore, takenNumber } from './postgres-numbering.ts';
import { TargetReaderView, type ViewReading } from './postgres-reader-view.ts';
import { inWarehouse, marts, warehouse } from './postgres-schemas.ts';
import {
  PostgresSession,
  type Queries,
  type Statement,
  fixedText,
} from './postgres-session.ts';
import { forgetShapes, recordShapes, renameShapes } from './postgres-shapes.ts';
import type { PostgresTable } from './postgres-table.ts';
import {
  warehouse as declaration,
  reloadsTable,
  writersTable,
} from './postgres-warehouse.ts';

const batchSize = 1000;
// A batch also flushes once its JSON reaches this size, so rows of large text
// or binary values are sent a few at a time rather than a thousand at once.
const batchBytes = 16 * 2 ** 20;
// Postgres takes at most 1 GB in one message (PQ_LARGE_MESSAGE_LIMIT), less
// a margin for the batch's brackets and the message framing.
const rowBytes = 2 ** 30 - 2 ** 20;
export const seq = '"_elt_seq"';
export const op = '"_elt_op"';

// Forgets the open reload of a target.
const endReload = `DELETE FROM ${reloadsTable} WHERE "target" = $1`;

// Makes the row of the owner of a target when there is none, gives the owner,
// and holds the row to the end of the transaction. A first commit, a commit
// that completes a reload and a clear each take the target with it, so the
// second waits until the first ended. DO NOTHING does not lock a row that is
// there, so a clear next to an open first commit would leave the rows of that
// commit.
const holdOwner = `INSERT INTO ${writersTable} AS "held" ("target", "writer") VALUES ($1, $2) ON CONFLICT ("target") DO UPDATE SET "writer" = "held"."writer" RETURNING "writer"`;

// How long swapping in a rebuilt target, or changing a target's shape in
// place, waits for its readers before the copy fails with lock_not_available
// (55P03), a system failure: the swap or the change waits for the next run,
// and no reader queues behind its wait for longer than this.
const swapTimeout = '3s';

// The SQLSTATEs that a cast of a stored value raises, in the check of
// #refuseInexactCast or in the ALTER of a column's type: text that does not
// parse (22P02) or a datetime that does not (22007, 22008), a time zone
// offset out of range (22009), a value the new type cannot read, such as a
// time zone Postgres does not know or hex of bytea with an odd number of
// digits (22023), a number out of its range (22003), and a type with no cast
// from the old one (42846).
const typeRefusals: ReadonlySet<string> = new Set([
  '22P02',
  '22003',
  '22007',
  '22008',
  '22009',
  '22023',
  '42846',
]);

// The SQLSTATEs of stored rows that break a constraint of the change, which
// a reload would meet again: a null in a column that becomes NOT NULL
// (23502), a repeated key (23505), and a value that a host's CHECK refuses
// once the ALTER of its column's type checks it again (23514).
const conflicts: ReadonlySet<string> = new Set(['23502', '23505', '23514']);

// How the stored rows refused a statement of the change that casts none of
// their values: on a conflict. Any other error is no refusal of the stored
// rows, such as a reader that holds the table past swapTimeout (55P03), an
// object of the host that the change cannot drop (2BP01) or a refusal that a
// cast already raised, and is thrown as it is.
const conflictOf = (cause: unknown): 'conflict' => {
  if (cause instanceof postgres.PostgresError && conflicts.has(cause.code))
    return 'conflict';
  throw cause;
};

// How the stored rows refused a cast of their values: on a value's type, or
// on a conflict as conflictOf gives it.
const refusalOf = (cause: unknown): 'type' | 'conflict' =>
  cause instanceof postgres.PostgresError && typeRefusals.has(cause.code)
    ? 'type'
    : conflictOf(cause);

// One side of a difference: a table, what tells its rows apart, and which
// of its rows count, all of them when rows is undefined.
type Side = {
  readonly table: string;
  readonly id: string;
  readonly rows?: string;
};

export abstract class PostgresWriter extends Writer<'postgres'> {
  readonly configuration: CopyConfiguration;
  protected readonly url: string;
  readonly table: PostgresTable;
  // Where the target keeps the rows that its commits replace or remove, and
  // how long it keeps a position readable.
  readonly #history: TargetHistory;
  readonly #retention: Temporal.Duration;
  readonly #comments: TargetComments;
  readonly #view: TargetReaderView;

  constructor(
    configuration: CopyConfiguration,
    url: string,
    table: PostgresTable,
    retention: Temporal.Duration,
  ) {
    super(configuration.stream);
    this.configuration = configuration;
    this.url = url;
    this.table = table;
    this.#retention = retention;
    this.#history = new TargetHistory(this.qualifiedName);
    const description = describeTarget(configuration, table.columns);
    const { missing } = description;
    if (missing.length > 0)
      throw new TypeError(
        `Reader view ${marts}.${table.name} needs JSON Schema descriptions for ${missing.join(', ')} of stream ${this.stream.name}`,
      );
    this.#comments = new TargetComments(description.table, {
      ...description.columns,
      committed_in: `Number of the commit that last wrote this row: the row of ${warehouse}._elt_commits with this number tells when, and in which load.`,
    });
    this.#view = new TargetReaderView(
      table.name,
      this.qualifiedName,
      this.#history.qualifiedName,
      shownColumns(table),
      new TargetComments(description.table, description.columns),
    );
  }

  // The DDL that creates the target, or adopts the stored one, at the first
  // commit, once the table exists, given the library's dedup indexes on it.
  // replacing: that commit replaces the target, so its rows are moot.
  protected abstract initialize(
    replacing: boolean,
    indexes: readonly string[],
  ): readonly string[];

  // Refuses, before anything is read, stored rows the load cannot keep.
  protected async inspect(_sql: Transaction): Promise<void> {}

  get qualifiedName(): string {
    return inWarehouse(this.table.raw);
  }

  // A table named name with the target's columns.
  #tableSQL(name: string): string {
    if (this.table.columns.length === 0)
      throw new TypeError('Resolve inferred columns before creating a table');
    return `${name} (${this.table.columns.map((column) => column.definition).join(', ')}, "loaded_at" TIMESTAMPTZ NOT NULL, "committed_in" INTEGER NOT NULL, ${version} TEXT)`;
  }

  // What a reload's hidden target needs once it is created, before the first
  // merge fills it, and once it takes the target's name.
  protected async build(_sql: Transaction, _into: string): Promise<void> {}
  protected async adopt(_sql: Transaction): Promise<void> {}

  // What the target needs once a commit that replaces it removed the rows
  // that leave, before the records that enter: initialize made the rest.
  protected get replaced(): readonly string[] {
    return [];
  }

  // What a commit writes into each row: its values, when its load began,
  // its number, and the hash of its values.
  protected get written(): string[] {
    return [
      ...this.table.columns.map((column) => column.quotedName),
      '"loaded_at"',
      '"committed_in"',
      version,
    ];
  }

  // The staged values of each row, and what the commit writes beside them,
  // as literals: a statement with parameters is described before it runs,
  // which would hold back the statements sent after it.
  protected staged({ loadedAt, committedIn }: Written): string {
    return `${this.table.columns.map((column) => column.quotedName).join(', ')}, '${Temporal.Instant.from(loadedAt).toString()}'::timestamptz, ${Math.trunc(committedIn)}, ${version}`;
  }

  // A value whose text is past V8's longest string fails its stream, naming
  // its column and the record's key.
  protected encode(record: unknown): EncodedValue[] {
    return this.table.columns.map((column) => {
      try {
        return column.encode(record);
      } catch (cause) {
        if (!(cause instanceof RangeError)) throw cause;
        throw this.#tooLarge(
          record,
          `the text of its value in column ${column.name} is longer than Node.js can hold in one string`,
          { cause },
        );
      }
    });
  }

  // The stage row of a deletion. Only a load that identifies rows by key can
  // remove one.
  protected deletionRow(_operation: DeleteOperation): EncodedValue[] {
    throw new TypeError('Only deduplicating loads can apply deletions');
  }

  // An overwrite replaces the target at its first commit.
  protected get replaces(): boolean {
    return false;
  }

  // Which rows of the stage a commit that replaces the target keeps, as a
  // condition on them.
  protected kept(_stage: string): string {
    return `${op} = 'R'`;
  }

  // Moves the staged operations into the target, or the hidden target of a
  // reload; every row of a run shares its loaded_at, and each row names the
  // commit that wrote it. history keeps the rows of the target that the
  // merge replaces or removes, as it follows the target in the commit; it is
  // null for a hidden target, whose rows no reader saw. kept names the
  // columns that into stores and the stream no longer has: a row that the
  // merge writes has null there. Gives the statements unsent, so the commit
  // sends them with its others.
  protected merge(
    sql: Transaction,
    stage: string,
    written: Written,
    into: string,
    _history: FollowedHistory | null,
    _kept: readonly string[],
  ): Statement[] {
    return [
      sql.unsafe(
        `INSERT INTO ${into} (${this.written.join(', ')}) SELECT ${this.staged(written)} FROM ${stage} WHERE ${op} = 'R' ORDER BY ${seq}`,
      ),
    ];
  }

  // The ids of the rows of left that no row of right matches, as multisets:
  // the k-th copy of some values on one side matches the k-th copy of the
  // same values on the other, so no key is needed.
  #unmatched(left: Side, right: Side): string {
    const numbered = ({ table, id, rows }: Side) =>
      `SELECT ${id} AS "row", ${version} AS "hash", row_number() OVER (PARTITION BY ${version} ORDER BY ${id}) AS "copy" FROM ${table}${rows === undefined ? '' : ` WHERE ${rows}`}`;
    return `SELECT "mine"."row" FROM (${numbered(left)}) AS "mine" LEFT JOIN (${numbered(right)}) AS "theirs" ON "theirs"."hash" = "mine"."hash" AND "theirs"."copy" = "mine"."copy" WHERE "theirs"."row" IS NULL`;
  }

  // Replaces the rows of the target with the records that the stage keeps,
  // by difference: the history keeps each row of the target that no record
  // matches, and the row goes; a row with a match stays as it is, with its
  // commit and its loaded_at; and each record that no row matches enters
  // with this commit. What stays matches records, so it fits the index of
  // the mode, which the records that enter then fit too. history is the
  // target's, as the commit's claim made it follow the target. Gives the
  // statements unsent, so the commit sends them with its others.
  #replace(
    sql: Transaction,
    stage: string,
    written: Written,
    history: FollowedHistory,
  ): Statement[] {
    const target = { table: this.qualifiedName, id: 'ctid' };
    const staged = { table: stage, id: seq, rows: this.kept(stage) };
    return [
      ...history.remove(
        sql,
        written.committedIn,
        ` WHERE "_elt_old".ctid IN (${this.#unmatched(target, staged)})`,
      ),
      ...this.replaced.map((statement) => sql.unsafe(statement)),
      sql.unsafe(
        `INSERT INTO ${this.qualifiedName} (${this.written.join(', ')}) SELECT ${this.staged(written)} FROM ${stage} WHERE ${seq} IN (${this.#unmatched(staged, target)}) ORDER BY ${seq}`,
      ),
    ];
  }

  // The existing library-owned dedup indexes on this table.
  #dedupIndexes(sql: Transaction) {
    return sql.unsafe<{ indexname: string }[]>(
      String.raw`SELECT indexname FROM pg_indexes WHERE schemaname = $1 AND tablename = $2 AND indexname LIKE '\_elt\_dedup\_%'`,
      [warehouse, this.table.raw],
      fixedText,
    );
  }

  // The owner lives beside the table it guards. A dropped table releases it,
  // since nothing it held remains.
  #owner(sql: Transaction) {
    return sql.unsafe<{ writer: string }[]>(
      `SELECT "writer" FROM ${writersTable} WHERE "target" = $1 AND to_regclass(format('%I.%I', $2::text, "target")) IS NOT NULL`,
      [this.table.raw, warehouse],
      fixedText,
    );
  }

  #refuse([row]: readonly { writer: string }[], writer: string): void {
    if (row !== undefined && row.writer !== writer)
      throw new TargetOwnedError(this.table.name, row.writer, writer);
  }

  // Records the owner with the target's first commit, in its transaction, and
  // takes it again with the commit that completes a reload.
  // Prepare refused an owner it found, but another writer that prepared at
  // the same time can have committed since: its owner refuses this commit,
  // which then leaves neither its rows nor its checkpoint.
  // The two statements go out together, when this is called, and run in
  // order in the commit's transaction, which fails with the first of them
  // that fails; the refusal sends nothing after them.
  async #own(sql: Transaction, writer: string): Promise<void> {
    const [, [row]] = await Promise.all([
      sql.unsafe(
        `DELETE FROM ${writersTable} WHERE to_regclass(format('%I.%I', $1::text, "target")) IS NULL`,
        [warehouse],
        fixedText,
      ),
      sql.unsafe(holdOwner, [this.table.raw, writer], fixedText),
    ]);
    if (row?.writer !== writer)
      throw new TargetOwnedError(this.table.name, String(row?.writer), writer);
  }

  // The first commit's DDL, which creates or adopts the target, its indexes,
  // its history and its description from what prepare found, as one text
  // that runs once the commit has its number. Gives it, and the history as
  // it then follows the target.
  #claim(found: Found, replacing: boolean): [string, FollowedHistory] {
    const [history, followed] = this.#history.claimed(
      this.qualifiedName,
      [...found.columns, ...found.kept],
      found.history,
      takenNumber,
    );
    return [
      [
        `CREATE TABLE IF NOT EXISTS ${this.#tableSQL(this.qualifiedName)}`,
        ...recordShapes(this.table.raw, found.columns),
        ...this.initialize(replacing, found.indexes),
        ...history,
        found.comments,
        this.#view.described(found.view),
      ].join('; '),
      followed,
    ];
  }

  // The history in the target's shape, and the target's description. change
  // gives the number of the commit that changes the target's shape.
  async #describe(
    sql: Transaction,
    change: () => Promise<number>,
  ): Promise<void> {
    await this.#history.create(sql, this.qualifiedName, change);
    await sql.unsafe(await this.#description(sql));
  }

  // The text that describes the target: the comments of the table, and its
  // reader view, which reads each column of the target from its history too.
  // Its reads go out when this is called.
  #description(sql: Transaction): Promise<string> {
    return Promise.all([
      this.#comments.formatted(sql, 'TABLE', warehouse, this.table.raw),
      this.#view.reading(sql),
    ]).then(([table, view]) => `${table};${this.#view.described(view)}`);
  }

  // The field's values in each of the tables and in the history: while a
  // reload is open, the rows of the target and of its hidden target both
  // still refer to files, and a row of the history keeps its file for a
  // reading as of a position before the commit that replaced it. stop is
  // the signal of the load's owner, which a clear does not have.
  private values(
    sql: Queries,
    clock: Clock,
    stop: AbortSignal | undefined,
    tables: () => readonly string[],
  ): FieldValues {
    const { table, url } = this;
    return async function* (field) {
      const column = table.columns.find((column) => column.field === field);
      if (column === undefined)
        throw new TypeError(`Unknown target field: ${field}`);
      for (const name of tables()) {
        const present = await sql.unsafe(
          'SELECT 1 FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 AND column_name = $3',
          [warehouse, name, column.name],
        );
        if (present.length === 0) continue;
        for await (const rows of boundedCursor(
          sql.unsafe(
            `SELECT ${column.quotedName} AS value FROM ${inWarehouse(name)}`,
          ),
          { url, clock, signal: stop },
        ))
          for (const row of rows) yield row.value;
      }
    };
  }

  // A clear of a stored table is a load of one commit of its connection, in
  // the transaction that resets the copy's checkpoint (elt ADR 0054).
  override async clear(
    { writer, clock, connection: connector, reset }: Clearing<'postgres'>,
    committed?: (values: FieldValues) => Promise<void>,
  ): Promise<void> {
    await using connection = new PostgresSession(this.url, 'elt');
    // The host applied the warehouse declaration; a clear only checks it.
    await declaration.check(postgresSession(connection.sql));
    await reset(async ({ queryable }) => {
      // After a plain read of the owner, another writer could commit its
      // first load, and the clear would then delete its rows and its owner
      // while its checkpoint stays.
      const [row] = await queryable.query(holdOwner, [this.table.raw, writer]);
      if (row?.writer !== writer)
        throw new TargetOwnedError(
          this.table.name,
          String(row?.writer),
          writer,
        );
      // Emptied, not dropped: the views built on the table keep working.
      // The rows it removes are forgotten: each position before the
      // clear expires, so the history keeps none of them.
      const [table] = await queryable.query(
        'SELECT to_regclass($1) IS NOT NULL AS "exists"',
        [this.qualifiedName],
      );
      if (table?.exists === true) {
        const committedIn = await commitOnce(
          queryable,
          connector,
          new Date(clock.Date.now()),
          this.#retention,
        );
        await queryable.query(`DELETE FROM ${this.qualifiedName}`, []);
        await expireBefore(queryable, committedIn, 'clear');
        await queryable.query(this.#history.expiry, []);
      }
      // Clearing a copy also abandons the reload it left open.
      for (const statement of this.#droppingHidden)
        await queryable.query(statement, []);
      await queryable.query(endReload, [this.table.raw]);
      await queryable.query(`DELETE FROM ${writersTable} WHERE "target" = $1`, [
        this.table.raw,
      ]);
    });
    await committed?.(
      this.values(connection.sql, clock, undefined, () => [
        this.table.raw,
        this.#history.name,
      ]),
    );
  }

  get #hash(): string {
    return hash('sha256', this.qualifiedName).slice(0, 40);
  }

  // One staged row as JSON. A row too large to send even alone, past V8's
  // longest string or Postgres's largest message, fails its stream, naming the
  // column that holds the most and the record's key.
  #serialize(row: EncodedValue[], record: unknown): string {
    let text: string | undefined;
    try {
      text = JSON.stringify(row);
    } catch (error) {
      if (!(error instanceof RangeError)) throw error;
    }
    if (text !== undefined && Buffer.byteLength(text) <= rowBytes) return text;
    const { columns } = this.table;
    const sizes = columns.map((column) => {
      const value: unknown = Reflect.get(Object(record), column.field);
      return typeof value === 'string' ? Buffer.byteLength(value) : 0;
    });
    const largestSize = Math.max(...sizes);
    const largest = columns[sizes.indexOf(largestSize)];
    throw this.#tooLarge(
      record,
      `its largest value, in column ${String(largest?.name)}, is ${largestSize} bytes, and Postgres takes at most 1 GB in one message`,
    );
  }

  #tooLarge(record: unknown, why: string, options?: ErrorOptions): RangeError {
    const key = Object.fromEntries(
      this.stream.primaryKey.map((field) => [
        field,
        Reflect.get(Object(record), field),
      ]),
    );
    return new RangeError(
      `A record of ${this.qualifiedName} with key ${JSON.stringify(key)} is too large to stage: ${why}`,
      options,
    );
  }

  // A reload's hidden target, beside the target and invisible to readers.
  get #hiddenName(): string {
    return `_elt_next_${this.#hash}`;
  }

  get #hidden(): string {
    return inWarehouse(this.#hiddenName);
  }

  get #droppingHidden(): readonly string[] {
    return [
      `DROP TABLE IF EXISTS ${this.#hidden}`,
      forgetShapes(this.#hiddenName),
    ];
  }

  // Swaps a completed reload's hidden target in last, when the target no
  // longer has the stream's shape, so readers of the stored table wait only
  // for the swap, not the reload. A reader that holds it past the timeout
  // fails the copy until the next run. The views that read the target, its
  // history or its reader view read the swapped-in table, and it keeps the
  // target's privileges.
  // Its rows are new to readers at this commit, and the history keeps every
  // row of the target it replaces, unless the change retypes a column that the
  // history keeps other than by a widening, or changes its shape: each position
  // before it then expires, and the history keeps none of the rows.
  async #swap(sql: Transaction, committedIn: number): Promise<void> {
    await sql.unsafe(`SET LOCAL lock_timeout = '${swapTimeout}'`);
    await sql.unsafe(`UPDATE ${this.#hidden} SET "committed_in" = $1`, [
      committedIn,
    ]);
    await rebindDependents(sql, this.#readable, async () => {
      await this.#view.drop(sql);
      const [target] = await sql.unsafe(
        'SELECT to_regclass($1) IS NOT NULL AS "exists"',
        [this.qualifiedName],
      );
      if (target?.exists === true)
        await this.#history.keep(
          sql,
          committedIn,
          this.qualifiedName,
          `FROM ${this.qualifiedName} AS "_elt_old"`,
        );
      await sql.unsafe(`DROP TABLE IF EXISTS ${this.qualifiedName}`);
      await sql.unsafe(
        [
          `ALTER TABLE ${this.#hidden} RENAME TO ${this.table.quotedRaw}`,
          ...renameShapes(this.#hiddenName, this.table.raw),
        ].join('; '),
      );
      await this.adopt(sql);
      await this.#describe(sql, async () => committedIn);
    });
  }

  // What readers and the views built on them read of the target.
  get #readable(): string[] {
    return [
      this.qualifiedName,
      this.#history.qualifiedName,
      this.#view.qualifiedName,
    ];
  }

  // Gives a completed reload's rows to a target that still has the stream's
  // shape, in place and by difference: the history keeps each row of the
  // target that no row of the hidden target matches, and the row goes; a row
  // with a match stays, with its commit and its loaded_at, and the target
  // keeps its indexes, its triggers and what depends on it. Each row of the
  // hidden target that no row matches enters with this commit, and the
  // loaded_at of the load that wrote it.
  async #reloadInPlace(
    sql: Transaction,
    committedIn: number,
    target: Side = { table: this.qualifiedName, id: 'ctid' },
  ): Promise<void> {
    const reloaded = { table: this.#hidden, id: 'ctid' };
    await this.#history.remove(
      sql,
      committedIn,
      this.qualifiedName,
      ` WHERE "_elt_old".ctid IN (${this.#unmatched(target, reloaded)})`,
    );
    await sql.unsafe(
      `INSERT INTO ${this.qualifiedName} (${this.written.join(', ')}) SELECT ${this.table.columns.map((column) => column.quotedName).join(', ')}, "loaded_at", $1::integer, ${version} FROM ${this.#hidden} WHERE ctid IN (${this.#unmatched(reloaded, target)}) ORDER BY ctid`,
      [committedIn],
    );
    await sql.unsafe(this.#droppingHidden.join('; '));
  }

  // Gives a completed reload of some partitions their rows of the hidden
  // target, in place and by difference: the rows of the target in those
  // partitions are replaced as #reloadInPlace replaces a whole target, and
  // the rows of every other partition stay as they are.
  async #reloadPartitionsInPlace(
    sql: Transaction,
    partitions: readonly Partition[],
    committedIn: number,
  ): Promise<void> {
    const scoped = quoteIdentifier(`_elt_reloaded_${this.#hash}`);
    const [within, values] = this.#within(partitions);
    await sql.unsafe(`DROP TABLE IF EXISTS pg_temp.${scoped}`);
    await sql.unsafe(
      `CREATE TEMP TABLE ${scoped} AS SELECT ctid AS "row" FROM ${this.qualifiedName} WHERE ${within}`,
      values,
    );
    await this.#reloadInPlace(sql, committedIn, {
      table: this.qualifiedName,
      id: 'ctid',
      rows: `ctid IN (SELECT "row" FROM pg_temp.${scoped})`,
    });
    await sql.unsafe(`DROP TABLE pg_temp.${scoped}`);
  }

  // Gives a stored column the type and the shape that the stream declares. A
  // column with no stored value takes any, as after a clear, and also when
  // Postgres has no cast between the two types.
  // A stored value of a changed shape is never converted, since a struct has
  // exactly its declared fields, so no stored value fits a struct that gained
  // one. difference says how the shape changed, when it did.
  async #retype(
    sql: Transaction,
    column: PostgresColumn,
    existing: StoredColumn,
    type: string,
    difference: string | undefined,
  ): Promise<void> {
    const { quotedName: name } = column;
    const rowsWithValue = await sql.unsafe(
      `SELECT 1 FROM ${this.qualifiedName} WHERE ${name} IS NOT NULL LIMIT 1`,
    );
    const holdsValue = rowsWithValue.length > 0;
    if (holdsValue && difference !== undefined)
      throw new StoredRowsRefusedError(
        this.qualifiedName,
        this.stream.name,
        'type',
        new TypeError(difference),
      );
    if (existing.type === type) return;
    if (holdsValue) await this.#refuseInexactCast(sql, column, existing.type);
    try {
      await sql.unsafe(
        `ALTER TABLE ${this.qualifiedName} ALTER COLUMN ${name} TYPE ${type} USING ${holdsValue ? name : 'NULL'}::${type}`,
      );
    } catch (cause) {
      throw new StoredRowsRefusedError(
        this.qualifiedName,
        this.stream.name,
        refusalOf(cause),
        cause,
      );
    }
  }

  // Refuses a cast of column from its stored type from that would change a
  // stored value, such as double precision 1.5 to bigint 2, before the ALTER,
  // as a STRICT SQLite table refuses it: each value that is not null must
  // cast back to itself. A cast from text is the parse the load applies to
  // each value of the new type, so it is trusted, and a value it cannot parse
  // fails the ALTER.
  async #refuseInexactCast(
    sql: Transaction,
    column: PostgresColumn,
    from: string,
  ): Promise<void> {
    if (from === 'text') return;
    const { quotedName: name, storageType: to } = column;
    let changes: unknown[];
    try {
      changes = await sql.unsafe(
        `SELECT 1 FROM ${this.qualifiedName} WHERE ${name} IS NOT NULL AND ${name}::${to}::${from} IS DISTINCT FROM ${name} LIMIT 1`,
      );
    } catch (cause) {
      throw new StoredRowsRefusedError(
        this.qualifiedName,
        this.stream.name,
        refusalOf(cause),
        new TypeError(
          `column ${name} does not cast to ${to}: ${errorMessage(cause)}`,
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
          `column ${name} holds a value that a cast to ${to} would change`,
        ),
      );
  }

  // Brings a stored table the stream no longer fits to its shape in place,
  // keeping every row, as Airbyte's Postgres destination does: a column the
  // stream added is added nullable, one it no longer has stays, nullable and
  // out of the reader view, a changed type is cast, and NOT NULL and the
  // primary key follow the target's explicit key columns. A kept column that
  // the stream has again shows its values again, or is made again empty when
  // it has another type or shape. A value of any other column that will not
  // cast exactly, or rows that repeat a new key, fail the load, naming the
  // column, and the savepoint leaves the table as it was, unless afterRefusal
  // reloads the stream from its upstream instead, into a hidden target that
  // complete() swaps in (ADR 0052).
  // Readers wait for the change as they wait for a swap, and the views that
  // read the target, its history or its reader view read it again after the
  // change.
  // A row with a value in a column that the change makes again or casts loses
  // or changes the value, so it is a new version, in a commit of the load of its
  // own: the history keeps the row as it was, when it can follow the change.
  // Its row hash counted the old value, so it becomes NULL, which matches no
  // record until a commit writes the row again. A column that the change adds
  // is NULL in each row, which a row hash does not count, so it makes no new
  // version.
  // A change of type that the history cannot follow by a widening, or a changed
  // shape of a nested column, makes the change a commit too, which expires each
  // position before it, so the history keeps none of the rows.
  async #evolve(
    sql: Transaction,
    stage: string,
    load: PostgresLoad,
    shown: readonly string[] | null,
  ): Promise<'load' | 'reload'> {
    await sql.unsafe('SAVEPOINT elt_evolve');
    try {
      await this.#change(sql, stage, load, shown);
      await sql.unsafe('RELEASE SAVEPOINT elt_evolve');
      return 'load';
    } catch (error) {
      if (!(error instanceof StoredRowsRefusedError)) throw error;
      const reload = afterRefusal({
        error,
        stream: this.stream,
        destinationSyncMode: this.configuration.destinationSyncMode,
      });
      await sql.unsafe('ROLLBACK TO SAVEPOINT elt_evolve');
      return reload;
    }
  }

  // The change of #evolve, which fails with a StoredRowsRefusedError when the
  // stored rows do not fit it. shown is the columns of the stored reader view,
  // or null when none is stored.
  async #change(
    sql: Transaction,
    stage: string,
    load: PostgresLoad,
    shown: readonly string[] | null,
  ): Promise<void> {
    let changedIn: number | undefined;
    const change = async () => (changedIn ??= await load.number(sql));
    await sql.unsafe(`SET LOCAL lock_timeout = '${swapTimeout}'`);
    // Postgres keeps the primary key as a constraint apart from NOT NULL, and
    // refuses to drop NOT NULL from a column it covers.
    const storedKey = await sql.unsafe<{ conname: string; attname: string }[]>(
      "SELECT c.conname, a.attname FROM pg_constraint c JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY (c.conkey) WHERE c.conrelid = to_regclass($1) AND c.contype = 'p'",
      [this.qualifiedName],
    );
    const key = this.table.columns.filter((column) => column.isPrimaryKey);
    const rekeyed = !isDeepStrictEqual(
      storedKey.map(({ attname }) => attname).toSorted(),
      key.map(({ name }) => name).toSorted(),
    );
    const stored = new Map(
      (await storedColumns(sql, this.qualifiedName)).map((column) => [
        column.name,
        column,
      ]),
    );
    const staged = await storedColumns(sql, `pg_temp.${stage}`);
    const types = new Map(staged.map(({ name, type }) => [name, type]));
    const differences = changedShapes(
      this.table.columns,
      stored.values(),
      identifiers,
    );
    const { kept, returning } = keptColumns(
      this.table.columns,
      stored.values(),
      shown,
      identifiers,
    );
    const retyped = this.table.columns.filter(({ name }) => {
      const existing = stored.get(name);
      return existing !== undefined && existing.type !== types.get(name);
    });
    const remade = this.table.columns.filter(
      (column) =>
        returning.has(column.name) &&
        (retyped.includes(column) || differences.has(column.name)),
    );
    const changed = [...new Set([...retyped, ...remade])]
      .map(({ quotedName }) => `${quotedName} IS NOT NULL`)
      .join(' OR ');
    await rebindDependents(sql, this.#readable, async () => {
      await this.#view.drop(sql);
      if (changed !== '') {
        const committedIn = await change();
        await this.#history.keep(
          sql,
          committedIn,
          this.qualifiedName,
          `FROM ${this.qualifiedName} AS "_elt_old" WHERE ${changed}`,
        );
        await sql.unsafe(
          `UPDATE ${this.qualifiedName} SET "committed_in" = $1, "loaded_at" = $2::text::timestamptz, ${version} = NULL WHERE ${changed}`,
          [committedIn, load.loadedAt],
        );
      }
      try {
        const [constraint] = storedKey;
        if (rekeyed && constraint !== undefined)
          await sql.unsafe(
            `ALTER TABLE ${this.qualifiedName} DROP CONSTRAINT ${quoteIdentifier(constraint.conname)}`,
          );
        for (const name of kept)
          if (stored.get(name)?.required === true)
            await sql.unsafe(
              `ALTER TABLE ${this.qualifiedName} ALTER COLUMN ${quoteIdentifier(name)} DROP NOT NULL`,
            );
        for (const column of this.table.columns) {
          const type = types.get(column.name);
          if (type === undefined)
            throw new TypeError(
              `The stage of ${this.qualifiedName} has no column ${column.name}`,
            );
          if (remade.includes(column)) {
            await sql.unsafe(
              `ALTER TABLE ${this.qualifiedName} DROP COLUMN ${column.quotedName}`,
            );
            stored.delete(column.name);
          }
          const existing = stored.get(column.name);
          if (existing === undefined) {
            await sql.unsafe(
              `ALTER TABLE ${this.qualifiedName} ADD COLUMN ${column.quotedName} ${type}`,
            );
            continue;
          }
          const difference = differences.get(column.name);
          if (existing.type !== type || difference !== undefined)
            await this.#retype(sql, column, existing, type, difference);
          if (existing.required !== column.isPrimaryKey)
            await sql.unsafe(
              `ALTER TABLE ${this.qualifiedName} ALTER COLUMN ${column.quotedName} ${column.isPrimaryKey ? 'SET' : 'DROP'} NOT NULL`,
            );
        }
        await sql.unsafe(
          recordShapes(this.table.raw, fitting(this.table, staged)).join('; '),
        );
        if (rekeyed && key.length > 0)
          await sql.unsafe(
            `ALTER TABLE ${this.qualifiedName} ADD PRIMARY KEY (${key.map(({ quotedName }) => quotedName).join(', ')})`,
          );
      } catch (cause) {
        throw new StoredRowsRefusedError(
          this.qualifiedName,
          this.stream.name,
          conflictOf(cause),
          cause,
        );
      }
      await this.#describe(sql, change);
    });
  }

  // The rows of one partition, or every row when the stream is not
  // partitioned, as a WHERE clause over the target's or the stage's columns.
  #scope(partition: Partition | null): [string, string[]] {
    if (partition === null) return ['', []];
    const [condition, values] = this.#within([partition]);
    return [` WHERE ${condition}`, values];
  }

  // The rows of any of the partitions, as a condition over the target's or
  // the stage's columns, with one JSON parameter for each partition: NULL for
  // a row that does not name its partition, such as a staged DELETE whose
  // key leaves the partition out.
  #within(partitions: readonly Partition[]): [string, string[]] {
    const each = partitions.map((partition, index) =>
      this.#partition(partition, `$${index + 1}::text::json`),
    );
    return [
      each.length === 0
        ? 'FALSE'
        : each.map(([condition]) => `(${condition})`).join(' OR '),
      each.map(([, value]) => value),
    ];
  }

  #partition(partition: Partition, parameter: string): [string, string] {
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
      columns
        .map(
          (column, index) =>
            `${column.quotedName} = ${column.valueFrom(parameter, index)}`,
        )
        .join(' AND '),
      JSON.stringify(columns.map((column) => column.encode(partition))),
    ];
  }

  // The partitions that an open reload of the target reloads, in the
  // writer's own table beside it, written in the commit that opens or
  // continues the reload, so a run that resumes the reload continues it. A
  // reload of the whole stream has no row.
  #reloads(sql: Queries) {
    return sql.unsafe<{ partitions: string }[]>(
      `SELECT "partitions" FROM ${reloadsTable} WHERE "target" = $1`,
      [this.table.raw],
      fixedText,
    );
  }

  #reloading([row]: readonly { partitions: string }[]): Reloads {
    return row === undefined
      ? wholeStream
      : new SomePartitions(
          readPartitions(this.stream, JSON.parse(row.partitions)),
        );
  }

  async #reload(sql: Transaction, reloads: Reloads): Promise<void> {
    if (!(reloads instanceof SomePartitions)) {
      await this.#reloaded(sql);
      return;
    }
    await sql.unsafe(
      `INSERT INTO ${reloadsTable} ("target", "partitions") VALUES ($1, $2) ON CONFLICT ("target") DO UPDATE SET "partitions" = excluded."partitions"`,
      [this.table.raw, JSON.stringify(reloads.partitions)],
      fixedText,
    );
  }

  async #reloaded(sql: Queries): Promise<void> {
    await sql.unsafe(endReload, [this.table.raw], fixedText);
  }

  // One stream's load. Operations wait in a session-private TEMP stage, so no
  // other session sees them and a crash leaves nothing behind. prepare only
  // refuses, evolves a stored table the stream no longer fits unless the load
  // overwrites it, or the stream lists every row, its load keeps no past
  // sync's rows (not append) and the new type refuses its rows, which
  // reload, and stages, so a run that fails before a commit leaves no rows
  // behind.
  // Each commit is one transaction that merges the stage, with the result of
  // applying its operations one at a time, into the target, or into a
  // reload's hidden target until complete() gives its rows to the target.
  // The first commit also creates the target, or the hidden target of a new
  // reload.
  async prepare(
    load: PostgresLoad,
    { writer, reloading }: { writer: string; reloading: boolean },
  ): Promise<Stage<'postgres'>> {
    const { sql } = load;
    const stage = quoteIdentifier(`_elt_stage_${this.#hash}`);
    // The rows of a commit that belong to the partitions a reload reloads.
    const reloadStage = quoteIdentifier(`_elt_reload_stage_${this.#hash}`);
    const staging = (table: string) =>
      `CREATE TEMP TABLE ${table} (${seq} BIGINT PRIMARY KEY, ${op} TEXT NOT NULL, ${this.table.columns.map((column) => `${column.quotedName} ${column.storageType}`).join(', ')}, ${version} TEXT)`;
    // What an open reload reloads; the whole stream until a RESET of a
    // partition opens one.
    let reloads: Reloads = wholeStream;
    // What the first commit creates or adopts the target from: under the
    // ownership rule no other writer changes it between, and a hand-made
    // change fails that commit, which the next run's prepare reads again.
    let found: Found;
    let mode: ReloadMode = await load.transaction(async (sql) => {
      // The stages and every read go out together, in this order; the
      // refusals then throw before prepare changes anything.
      const [
        owner,
        ,
        stored,
        storedHidden,
        staged,
        reloadRows,
        view,
        history,
        indexes,
        comments,
        viewComments,
      ] = await Promise.all([
        this.#owner(sql),
        sql.unsafe(
          `DROP TABLE IF EXISTS pg_temp.${stage}; ${staging(stage)}; DROP TABLE IF EXISTS pg_temp.${reloadStage}; ${staging(reloadStage)}`,
        ),
        storedColumns(sql, this.qualifiedName),
        storedColumns(sql, this.#hidden),
        storedColumns(sql, `pg_temp.${stage}`),
        this.#reloads(sql),
        this.#view.existing(sql),
        storedColumns(sql, this.#history.qualifiedName),
        this.#dedupIndexes(sql),
        this.#comments.formatted(sql, 'TABLE', warehouse, this.table.raw),
        this.#view.commenting(sql),
      ]);
      this.#refuse(owner, writer);
      this.#view.refuse(view, stored);
      const shown = view[0]?.columns ?? null;
      const { kept } = keptColumns(
        this.table.columns,
        stored,
        shown,
        identifiers,
      );
      found = {
        columns: fitting(this.table, staged),
        kept: stored.filter(({ name }) => kept.includes(name)),
        history,
        indexes: indexes.map(({ indexname }) => indexname),
        comments,
        view: { exists: view.length > 0, comments: viewComments },
      };
      const target = targetFit(this.table, stored, staged, shown);
      const hidden = hiddenFit(this.table, storedHidden, staged);
      let decided = reloadMode({
        reloading,
        destinationSyncMode: this.configuration.destinationSyncMode,
        target,
        hidden,
      });
      // A hidden target or a reload that no reload continues is a leftover
      // readers never saw.
      if (decided === 'continue') reloads = this.#reloading(reloadRows);
      else if (hidden !== 'missing' || reloadRows.length > 0)
        await Promise.all([
          sql.unsafe(this.#droppingHidden.join('; ')),
          this.#reloaded(sql),
        ]);
      if (decided === 'evolve') {
        decided = await this.#evolve(sql, stage, load, shown);
        // An evolve made the history follow the target, made the view again
        // and dropped the indexes of the columns it made again.
        if (decided === 'load') {
          const [history, indexes] = await Promise.all([
            storedColumns(sql, this.#history.qualifiedName),
            this.#dedupIndexes(sql),
          ]);
          found = {
            ...found,
            history,
            indexes: indexes.map(({ indexname }) => indexname),
            view: { ...found.view, exists: true },
          };
        }
      }
      if (decided === 'load' && !this.replaces) await this.inspect(sql);
      return decided;
    });
    const fresh = mode === 'create' || mode === 'reload';
    // The reload as the last commit left it, which a discard goes back to.
    let committed: { readonly mode: ReloadMode; readonly reloads: Reloads } = {
      mode,
      reloads,
    };
    const open = () => mode === 'reload' || mode === 'continue';
    const into = () => (open() ? this.#hidden : this.qualifiedName);
    // The columns that only the target stores: a hidden target has none.
    const kept = () => found.kept.map(({ name }) => name);
    const { columns } = this.table;
    // One JSON parameter per batch, cast back per column: no bind-parameter
    // limit. It is sent typed text (oid 25), the type its cast gives it, so
    // the driver sends it as given and waits for no Describe, at the first
    // run of the text too, which is new for each stream.
    const insert = `INSERT INTO ${stage} (${seq}, ${op}, ${columns.map((column) => column.quotedName).join(', ')}, ${version}) SELECT (row->>0)::bigint, row->>1, ${columns.map((column, index) => column.valueFrom('row', index + 2)).join(', ')}, row->>${columns.length + 2} FROM json_array_elements($1::text::json) AS row`;
    // Each staged row as its JSON, and how many bytes they add up to.
    let pending: string[] = [];
    let pendingBytes = 0;
    let next = 0;
    // The statement that stages the pending rows, unsent, so a commit sends
    // it with its first statements.
    const unsent = (): Statement[] => {
      if (pending.length === 0) return [];
      const rows = pending;
      pending = [];
      pendingBytes = 0;
      return [
        sql.unsafe(insert, [sql.typed(`[${rows.join(',')}]`, 25)], fixedText),
      ];
    };
    const flush = async () => {
      await Promise.all(unsent());
    };
    // Partitions the stage dropped, which the next commit empties in the
    // table it merges into.
    let resets: Partition[] = [];
    const drop = async () => {
      pending = [];
      pendingBytes = 0;
      resets = [];
      await sql.unsafe(`TRUNCATE ${stage}`);
    };
    // The target's history as it follows the target in a commit, which reads
    // the shapes of both with its first statements, and the statement that
    // makes it follow, which goes out with the merge; null while a reload of
    // the whole stream is open, as the commit merges into the hidden target
    // only.
    const following = async (sql: Transaction): Promise<Following | null> =>
      open() && !(reloads instanceof SomePartitions)
        ? null
        : this.#history.following(sql, this.qualifiedName, takenNumber);
    // The first commit claims the target: it owns the hidden target of a
    // reload, or creates or adopts the table, with its own first statements,
    // which go out with its number (see PostgresLoad.numbered); the load
    // checked the warehouse declaration, with _warehouse, marts and the
    // numbering. The claim makes the history follow the target. Later
    // commits find it claimed.
    const unclaimed = async (sql: Transaction): Promise<Following | null> => {
      if (open()) {
        const [, followed] = await Promise.all([
          this.#own(sql, writer),
          following(sql),
        ]);
        return followed;
      }
      const [claim, history] = this.#claim(found, this.replaces);
      await Promise.all([this.#own(sql, writer), sql.unsafe(claim)]);
      return [[], history];
    };
    let claiming = unclaimed;
    return {
      fresh,
      get reloading() {
        return open();
      },
      values: this.values(sql, load.clock, load.signal, () => [
        ...(open() ? [this.table.raw, this.#hiddenName] : [this.table.raw]),
        this.#history.name,
      ]),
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
          const [rows, values] = this.#scope(partition);
          await sql.unsafe(`DELETE FROM ${stage}${rows}`, values);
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
        const data = operation.type === 'RECORD' ? operation.data : undefined;
        const row =
          operation.type === 'RECORD'
            ? this.encode(data)
            : this.deletionRow(operation);
        const hashed =
          operation.type === 'RECORD' ? rowHash(columns, row) : null;
        const text = this.#serialize(
          [next++, operation.type === 'RECORD' ? 'R' : 'D', ...row, hashed],
          data,
        );
        const bytes = Buffer.byteLength(text);
        if (pendingBytes + bytes > batchBytes) await flush();
        pending.push(text);
        pendingBytes += bytes;
        if (pending.length >= batchSize || pendingBytes >= batchBytes)
          await flush();
      },
      // Each commit is one transaction, the checkpoint's when one commits
      // with it, on the load's one connection.
      commit: async (checkpoint) => {
        // The commit's statements after its number, unsent: they need no
        // answer of one another, so they go out together, in order, and the
        // first that fails fails the transaction with its own error.
        const merge = async (sql: Transaction): Promise<Statement[]> => {
          // A commit that claims the target of a load that replaces it.
          const replacing = this.replaces && claiming === unclaimed && !open();
          // The last rows go to the stage with the claim, after the number.
          // When the claim fails, the stage fails with 25P02, so the claim,
          // which goes out first, is awaited first and throws its own error.
          const [committedIn, followed] = await load.numbered(sql, async () => {
            const claimed = claiming(sql);
            const staged = Promise.all(unsent());
            staged.catch(() => {});
            const followed = await claimed;
            await staged;
            return followed;
          });
          if (mode === 'reload') {
            await sql.unsafe(this.#droppingHidden.join('; '));
            await sql.unsafe(
              [
                `CREATE TABLE ${this.#tableSQL(this.#hidden)}`,
                ...recordShapes(this.#hiddenName, found.columns),
              ].join('; '),
            );
            await this.build(sql, this.#hidden);
          }
          if (open()) await this.#reload(sql, reloads);
          const [follow, target] = followed ?? [[], null];
          // The rows of a hidden target were never shown, so only the target
          // keeps the rows a commit replaces.
          const history = open() ? null : target;
          const replaced = replacing ? history : null;
          const written = { loadedAt: load.loadedAt, committedIn };
          const statements: Statement[] = [...follow];
          for (const partition of resets) {
            const [rows, values] = this.#scope(partition);
            statements.push(
              ...(history === null
                ? [sql.unsafe(`DELETE FROM ${into()}${rows}`, values)]
                : history.remove(sql, committedIn, rows, values)),
            );
          }
          if (replaced !== null)
            statements.push(...this.#replace(sql, stage, written, replaced));
          else if (open() && reloads instanceof SomePartitions) {
            // The rows of the reloaded partitions go to the hidden target,
            // the others to the target. A DELETE whose key does not name
            // its partition goes to both, so the reload cannot bring back a
            // row that the source deleted.
            const [within, values] = this.#within(reloads.partitions);
            statements.push(
              sql.unsafe(
                `INSERT INTO ${reloadStage} SELECT * FROM ${stage} WHERE (${within}) IS TRUE OR (${op} = 'D' AND (${within}) IS NULL)`,
                values,
              ),
              sql.unsafe(
                `DELETE FROM ${stage} WHERE (${within}) IS TRUE`,
                values,
              ),
              ...this.merge(
                sql,
                stage,
                written,
                this.qualifiedName,
                target,
                kept(),
              ),
              ...this.merge(sql, reloadStage, written, this.#hidden, null, []),
              sql.unsafe(`TRUNCATE ${reloadStage}`),
            );
          } else
            statements.push(
              ...this.merge(
                sql,
                stage,
                written,
                into(),
                history,
                open() ? [] : kept(),
              ),
            );
          return [
            ...statements,
            sql.unsafe(`TRUNCATE ${stage}`),
            this.#history.expire(sql),
          ];
        };
        if (checkpoint === undefined)
          await load.transaction(async (sql, ending) => {
            await Promise.all([...(await merge(sql)), ending()]);
          });
        else {
          // write resolves once the merge's statements are sent, so they go
          // out with the checkpoint's own writes, which the store sends
          // after it. When one of them fails, each statement after it fails
          // with 25P02, the checkpoint's too, so the commit throws the
          // merge's own error.
          let merged: Promise<unknown> = Promise.resolve();
          try {
            await checkpoint(async () => {
              merged = Promise.all(await merge(load.sql));
              merged.catch(() => {});
            });
          } catch (error) {
            await merged;
            throw error;
          }
          await merged;
        }
        claiming = following;
        // Its first commit made the hidden target, so the reload continues.
        if (mode === 'reload') mode = 'continue';
        committed = { mode, reloads };
        resets = [];
      },
      // The swap is one transaction, the checkpoint's when one commits with
      // it. It takes the owner before the hidden target, as a clear takes them.
      complete: async (checkpoint) => {
        if (!open()) return;
        const swap = async (sql: Transaction) => {
          const [committedIn] = await load.numbered(sql, () =>
            this.#own(sql, writer),
          );
          const target = await storedFit(
            sql,
            this.table,
            this.qualifiedName,
            stage,
            this.#view,
          );
          // A reload of partitions keeps the target's shape: prepare evolves
          // a stored target before it loads.
          if (reloads instanceof SomePartitions && target === 'fits')
            await this.#reloadPartitionsInPlace(
              sql,
              reloads.partitions,
              committedIn,
            );
          else if (reloads instanceof SomePartitions)
            throw new TypeError(
              `${this.qualifiedName} changed its shape while some of its partitions reloaded; clear the copy to load it again`,
            );
          else if (target === 'fits')
            await this.#reloadInPlace(sql, committedIn);
          else await this.#swap(sql, committedIn);
          await this.#reloaded(sql);
          await this.#history.expire(sql);
        };
        if (checkpoint === undefined) await load.transaction(swap);
        else await checkpoint(() => swap(load.sql));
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
      // Each stream drops its own stages. Left to the end of the session,
      // the stages of every stream of a pass would go in one transaction, with
      // a lock for each object, which ran out of shared memory at 4,000
      // tables (ADR 0002).
      [Symbol.asyncDispose]: async () => {
        await load.closing.unsafe(
          `DROP TABLE pg_temp.${stage}; DROP TABLE pg_temp.${reloadStage}`,
        );
      },
    };
  }
}

// What prepare found that the first commit creates or adopts the target
// from: the columns that the stream needs, the columns that the target stores
// and the stream no longer has, the columns the history stored, the library's
// dedup indexes on the target, the target's comments, and the reader view.
type Found = {
  readonly columns: readonly StoredColumn[];
  readonly kept: readonly StoredColumn[];
  readonly history: readonly StoredColumn[];
  readonly indexes: readonly string[];
  readonly comments: string;
  readonly view: ViewReading;
};

// What each row a commit writes keeps: when its load began, and the number of
// the commit.
export type Written = {
  readonly loadedAt: string;
  readonly committedIn: number;
};
