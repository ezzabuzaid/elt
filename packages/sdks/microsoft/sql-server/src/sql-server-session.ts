import type { MssqlDataSource } from '@zukhruf/sql/mssql';
import type {
  SqlServerRow as ResultRow,
  SqlServerQueryable,
} from '@zukhruf/sql/sqlserver';

import {
  cellBoolean,
  cellNullableText,
  cellNumber,
  cellText,
} from './cells.ts';
import {
  type ChangePosition,
  ChangeSet,
  type SqlServerChange,
} from './change-set.ts';
import { type ColumnType, codecFor, declaredType } from './codecs/codec-for.ts';
import { ChangeHistoryExpiredError } from './errors.ts';
import { SqlServerColumn } from './sql-server-column.ts';
import { type SqlServerRead, readRows } from './sql-server-read.ts';
import { SqlServerRow } from './sql-server-row.ts';
import { type ChangeTracking, SqlServerTable } from './sql-server-table.ts';
import type { SqlServerValue } from './values.ts';

// Where the database's changes stand: the last committed Change Tracking
// version (null while tracking is off) and the last rowversion handed out.
// Either moving means some table changed.
export type SqlServerVersion = {
  readonly changeTracking: string | null;
  readonly rowversion: string;
};

// The options of a query of the values of every table. The signal cancels
// the query. lockTimeout is how many milliseconds the query waits for a lock
// that another session holds; without it, the query waits as long as the lock
// is held.
type GaugeQuery = {
  readonly signal?: AbortSignal;
  readonly lockTimeout?: number;
};

// User tables only: not the system's own, not external tables (their rows
// live elsewhere), and not the change tables CDC keeps.
const tablesQuery = `
SELECT t.object_id AS id, s.name AS [schema], t.name AS name,
  CONVERT(nvarchar(max), ep.value) AS description,
  CASE
    WHEN ctt.object_id IS NULL THEN 'off'
    WHEN HAS_PERMS_BY_NAME(QUOTENAME(s.name) + '.' + QUOTENAME(t.name), 'OBJECT', 'VIEW CHANGE TRACKING') = 1 THEN 'readable'
    ELSE 'denied'
  END AS change_tracking
FROM sys.tables AS t
JOIN sys.schemas AS s ON s.schema_id = t.schema_id
LEFT JOIN sys.extended_properties AS ep
  ON ep.class = 1 AND ep.major_id = t.object_id AND ep.minor_id = 0 AND ep.name = 'MS_Description'
LEFT JOIN sys.change_tracking_tables AS ctt ON ctt.object_id = t.object_id
WHERE t.is_ms_shipped = 0 AND t.is_external = 0 AND s.name <> 'cdc'
ORDER BY s.name, t.name`;

// For each table: how many statistics it has, the rows changed in their
// columns since each was last refreshed, and the last refresh.
const statisticsQuery = `
SELECT QUOTENAME(SCHEMA_NAME(t.schema_id)) + '.' + QUOTENAME(t.name) AS [table],
  CONCAT(COUNT(p.stats_id), ' ', SUM(p.modification_counter), ' ', CONVERT(varchar(27), MAX(p.last_updated), 126)) AS value
FROM sys.tables AS t
LEFT JOIN sys.stats AS st ON st.object_id = t.object_id
OUTER APPLY sys.dm_db_stats_properties(st.object_id, st.stats_id) AS p
GROUP BY t.schema_id, t.name`;

// For each table: the rows of its heap or clustered index, in every
// partition.
const rowCountsQuery = `
SELECT QUOTENAME(SCHEMA_NAME(t.schema_id)) + '.' + QUOTENAME(t.name) AS [table],
  CONVERT(varchar(20), SUM(p.rows)) AS value
FROM sys.tables AS t
JOIN sys.partitions AS p ON p.object_id = t.object_id AND p.index_id IN (0, 1)
GROUP BY t.schema_id, t.name`;

// For each table: the writes counted on its indexes since the engine
// started, and the last. A table with no usage row yet counts 0 writes, as
// it does after the first read makes its row, so a read moves nothing.
const lastWritesQuery = `
SELECT QUOTENAME(SCHEMA_NAME(t.schema_id)) + '.' + QUOTENAME(t.name) AS [table],
  CONCAT(COALESCE(SUM(u.user_updates), 0), ' ', CONVERT(varchar(23), MAX(u.last_user_update), 126)) AS value
FROM sys.tables AS t
LEFT JOIN sys.dm_db_index_usage_stats AS u
  ON u.object_id = t.object_id AND u.database_id = DB_ID()
GROUP BY t.schema_id, t.name`;

// TYPE_NAME(system_type_id) is the system type an alias type is built on; a
// login that cannot see an alias type would otherwise lose its columns. CLR
// types share one system type, so they keep their own name.
const columnsQuery = `
SELECT c.object_id AS id, c.name AS name, COALESCE(TYPE_NAME(c.system_type_id), ty.name) AS type,
  CAST(COALESCE(ty.is_assembly_type, CASE WHEN c.system_type_id = 240 THEN 1 ELSE 0 END) AS bit) AS clr,
  CAST(c.max_length AS int) AS max_length, CAST(c.precision AS int) AS precision, CAST(c.scale AS int) AS scale,
  c.is_nullable AS nullable, c.is_masked AS masked, c.collation_name AS collation,
  CONVERT(nvarchar(max), ep.value) AS description,
  HAS_PERMS_BY_NAME(QUOTENAME(OBJECT_SCHEMA_NAME(c.object_id)) + '.' + QUOTENAME(OBJECT_NAME(c.object_id)), 'OBJECT', 'SELECT', c.name, 'COLUMN') AS granted
FROM sys.columns AS c
JOIN sys.tables AS t ON t.object_id = c.object_id
LEFT JOIN sys.types AS ty ON ty.user_type_id = c.user_type_id
LEFT JOIN sys.extended_properties AS ep
  ON ep.class = 1 AND ep.major_id = c.object_id AND ep.minor_id = c.column_id AND ep.name = 'MS_Description'
WHERE t.is_ms_shipped = 0
ORDER BY c.object_id, c.column_id`;

// A table's tracking generation. A truncate starts its history over at the
// current version (begin_version) and re-enabling tracking recreates its
// change table (create_date); either way the changes before it are gone, and
// the minimum valid version alone does not show it when nothing else changed.
const generationQuery = `(SELECT CONVERT(varchar(20), ctt.begin_version) + '@' + CONVERT(varchar(30), it.create_date, 126)
  FROM sys.change_tracking_tables AS ctt
  JOIN sys.internal_tables AS it ON it.parent_object_id = ctt.object_id AND it.internal_type_desc = 'CHANGE_TRACKING'
  WHERE ctt.object_id = OBJECT_ID(@p0))`;

const primaryKeysQuery = `
SELECT ic.object_id AS id, c.name AS name
FROM sys.indexes AS i
JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
WHERE i.is_primary_key = 1
ORDER BY ic.object_id, ic.key_ordinal`;

// One run's connections to the database. Reads hold no transaction between
// statements, except one snapshot transaction around a Change Tracking delta
// when the database allows snapshot isolation.
export class SqlServerSession implements AsyncDisposable {
  // The database's own name, as the server spells it.
  readonly name: string;
  readonly #dataSource: MssqlDataSource;
  // ALLOW_SNAPSHOT_ISOLATION is on, so a delta can read in one snapshot.
  readonly #snapshot: boolean;

  constructor(
    dataSource: MssqlDataSource,
    name: string,
    snapshotIsolation: boolean,
  ) {
    this.#dataSource = dataSource;
    this.name = name;
    this.#snapshot = snapshotIsolation;
    Object.freeze(this);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.#dataSource[Symbol.asyncDispose]();
  }

  // Every user table, with the columns, primary key and Change Tracking the
  // login can read. The signal cancels the queries.
  async tables(options?: {
    readonly signal?: AbortSignal;
  }): Promise<SqlServerTable[]> {
    const read = (text: string) =>
      this.#dataSource.query(text, {}, { signal: options?.signal });
    const [tables, columns, keys] = await Promise.all([
      read(tablesQuery),
      read(columnsQuery),
      read(primaryKeysQuery),
    ]);
    const columnsOf = groupBy(columns);
    const keysOf = groupBy(keys);
    return tables.map((table) => {
      const id = cellNumber(table.id, 'object_id');
      const readable: SqlServerColumn[] = [];
      const unreadable: string[] = [];
      for (const row of columnsOf.get(id) ?? []) {
        const type: ColumnType = {
          name: cellNullableText(row.type, 'type'),
          clr: cellBoolean(row.clr, 'is_assembly_type'),
          maxLength: cellNumber(row.max_length, 'max_length'),
          precision: cellNumber(row.precision, 'precision'),
          scale: cellNumber(row.scale, 'scale'),
          collation: cellNullableText(row.collation, 'collation_name'),
        };
        const column = cellText(row.name, 'column name');
        if (row.granted !== 1) {
          unreadable.push(column);
          continue;
        }
        readable.push(
          new SqlServerColumn({
            name: column,
            type: declaredType(type),
            nullable: cellBoolean(row.nullable, 'is_nullable'),
            masked: cellBoolean(row.masked, 'is_masked'),
            description: cellNullableText(row.description, 'MS_Description'),
            codec: codecFor(type),
          }),
        );
      }
      const keyNames = (keysOf.get(id) ?? []).map((key) =>
        cellText(key.name, 'key column'),
      );
      const primaryKey = keyNames.flatMap(
        (key) => readable.find((column) => column.name === key) ?? [],
      );
      return new SqlServerTable({
        schema: cellText(table.schema, 'schema'),
        name: cellText(table.name, 'table'),
        description: cellNullableText(table.description, 'MS_Description'),
        columns: readable,
        unreadable,
        // A key the login cannot read in full cannot identify rows.
        primaryKey: primaryKey.length === keyNames.length ? primaryKey : [],
        changeTracking: trackingState(
          cellText(table.change_tracking, 'change tracking'),
        ),
      });
    });
  }

  async version(): Promise<SqlServerVersion> {
    const [row = {}] = await this.#dataSource.query(
      'SELECT CONVERT(varchar(20), CHANGE_TRACKING_CURRENT_VERSION()) AS change_tracking, CONVERT(varchar(20), CAST(@@DBTS AS bigint)) AS rowversion',
      {},
    );
    return Object.freeze({
      changeTracking: cellNullableText(
        row.change_tracking,
        'change tracking version',
      ),
      rowversion: cellText(row.rowversion, '@@DBTS'),
    });
  }

  // Where the statistics of each table stand, by its quoted name: SQL Server
  // counts the rows changed in each column that has statistics, and keeps the
  // count through a restart. A refresh of statistics sets their count back to
  // 0, so the value carries the time of the last refresh too. A table with no
  // statistics has no count, so its value never moves. A login that can read
  // a table can read its counts.
  statistics(options?: GaugeQuery): Promise<ReadonlyMap<string, string>> {
    return this.#gauge(statisticsQuery, 'statistics', options);
  }

  // How many rows each table holds, by its quoted name, as SQL Server keeps
  // it in the table's metadata: an insert, a delete or a TRUNCATE moves it,
  // also in a table whose statistics SQL Server has not built, but an update
  // does not. A login that can read a table can read its count.
  rowCounts(options?: GaugeQuery): Promise<ReadonlyMap<string, string>> {
    return this.#gauge(rowCountsQuery, 'row count', options);
  }

  // When SQL Server last wrote to each table, by its quoted name, and how
  // many writes it counted: any insert, update or delete moves it, also of a
  // column with no statistics, but not a TRUNCATE. A restart forgets both,
  // so the value of each table is then empty. A login needs VIEW SERVER
  // STATE to read them (VIEW DATABASE STATE on Azure SQL Database); without
  // it the query fails with SqlServerError 297, or 300 on SQL Server 2022 and
  // later, which names VIEW SERVER PERFORMANCE STATE first, or 262 on Azure
  // SQL Database, which names VIEW DATABASE PERFORMANCE STATE.
  lastWrites(options?: GaugeQuery): Promise<ReadonlyMap<string, string>> {
    return this.#gauge(lastWritesQuery, 'last write', options);
  }

  // Where a full read of the table starts in its change history: read it
  // before the rows, so a change made during the read is read again, never
  // missed.
  async changeTrackingPosition(table: SqlServerTable): Promise<ChangePosition> {
    const [row = {}] = await this.#dataSource.query(
      `SELECT CONVERT(varchar(20), CHANGE_TRACKING_CURRENT_VERSION()) AS version, ${generationQuery} AS generation`,
      { p0: table.quoted },
    );
    if (row.version === null || row.generation === null)
      throw new TypeError(
        `Change Tracking is off for ${table.quoted} in ${this.name}`,
      );
    return Object.freeze({
      version: cellText(row.version, 'change tracking version'),
      generation: cellText(row.generation, 'change tracking generation'),
    });
  }

  // Rows below this rowversion are committed; one at or above it may belong
  // to a transaction still open, so a read stops short of it.
  async minActiveRowversion(): Promise<string> {
    const [row = {}] = await this.#dataSource.query(
      'SELECT CONVERT(varchar(20), CAST(MIN_ACTIVE_ROWVERSION() AS bigint)) AS rowversion',
      {},
    );
    return cellText(row.rowversion, 'MIN_ACTIVE_ROWVERSION');
  }

  // Up to limit rows in primary key order, after the given position. The
  // whole key compares as a tuple, each part cast to its column's type, so
  // pages neither skip nor repeat rows that share a leading key value.
  async *page(
    table: SqlServerTable,
    after: readonly string[] | null,
    limit: number,
    read: SqlServerRead,
  ): AsyncGenerator<SqlServerRow> {
    if (!table.pageable)
      throw new TypeError(
        `${table.quoted} has no primary key a read can page by`,
      );
    const keys = table.primaryKey.map((column, index) => ({
      name: `t.${column.quoted}`,
      cast: castTo(column, `@p${index}`),
    }));
    const where =
      after === null
        ? ''
        : `WHERE ${keys
            .map(
              ({ name, cast }, index) =>
                `(${[
                  ...keys
                    .slice(0, index)
                    .map((prior) => `${prior.name} = ${prior.cast}`),
                  `${name} > ${cast}`,
                ].join(' AND ')})`,
            )
            .join(' OR ')}`;
    yield* this.#rows(
      table,
      `SELECT TOP (${count(limit)}) ${named(selection(table))} FROM ${table.quoted} AS t ${where} ORDER BY ${keys.map(({ name }) => name).join(', ')}`,
      after ?? [],
      read,
    );
  }

  // Up to limit rows whose rowversion is above `above` and below `below`, in
  // rowversion order.
  async *rowversions(
    table: SqlServerTable,
    above: string,
    below: string,
    limit: number,
    read: SqlServerRead,
  ): AsyncGenerator<SqlServerRow> {
    const column = table.rowversion;
    if (column === undefined)
      throw new TypeError(`${table.quoted} has no rowversion column`);
    const version = `t.${column.quoted}`;
    yield* this.#rows(
      table,
      `SELECT TOP (${count(limit)}) ${named(selection(table))} FROM ${table.quoted} AS t WHERE ${version} > ${castTo(column, '@p0')} AND ${version} < ${castTo(column, '@p1')} ORDER BY ${version}`,
      [above, below],
      read,
    );
  }

  // Every row, in no particular order.
  async *rows(
    table: SqlServerTable,
    read: SqlServerRead,
  ): AsyncGenerator<SqlServerRow> {
    yield* this.#rows(
      table,
      `SELECT ${named(selection(table))} FROM ${table.quoted} AS t`,
      [],
      read,
    );
  }

  // What changed in the table since a position in its change history: each
  // changed key once, with its row as it is now, or as a deletion. A position
  // from another generation, at the start of its generation, or outside the
  // history kept, has expired. With snapshot isolation the version, the check
  // and the changes come from one snapshot. Without it the version is read
  // first, so a change made during the read is read again next time, and the
  // check runs again after the read in case cleanup removed history
  // meanwhile.
  async changes(
    table: SqlServerTable,
    since: ChangePosition,
    read: SqlServerRead,
  ): Promise<ChangeSet> {
    const keys = table.primaryKey;
    const [first] = keys;
    if (first === undefined)
      throw new TypeError(
        `${table.quoted} has no primary key to track changes by`,
      );
    const changed = keys.flatMap((column) =>
      column.codec.select(`ct.${column.quoted}`),
    );
    const selected = selection(table);
    const text = `DECLARE @since bigint = CAST(@p0 AS bigint);
SELECT ${named([`CASE WHEN t.${first.quoted} IS NULL THEN 0 ELSE 1 END`, ...changed, ...selected])}
FROM CHANGETABLE(CHANGES ${table.quoted}, @since) AS ct
LEFT JOIN ${table.quoted} AS t ON ${keys.map((column) => `t.${column.quoted} = ct.${column.quoted}`).join(' AND ')}`;
    const width = 1 + changed.length + selected.length;
    const decoded = async function* (
      rows: AsyncIterable<ResultRow>,
    ): AsyncGenerator<SqlServerChange> {
      for await (const row of rows) {
        const [exists, ...values] = positional(row, width);
        yield exists === 1
          ? {
              type: 'upsert',
              row: new SqlServerRow(
                table,
                decode(table.columns, values.slice(changed.length)),
              ),
            }
          : {
              type: 'delete',
              key: decode(keys, values.slice(0, changed.length)),
            };
      }
    };
    if (!this.#snapshot) {
      const version = await check(this.#dataSource, table, since);
      const dataSource = this.#dataSource;
      return new ChangeSet(
        Object.freeze({ version, generation: since.generation }),
        (async function* () {
          yield* decoded(
            readRows(dataSource, text, { p0: since.version }, read),
          );
          await check(dataSource, table, since);
        })(),
        async () => {},
      );
    }
    // The snapshot transaction stays open while the reader takes its rows:
    // its work waits until the reader is done. A reader that stops early
    // ends the work with `stopped`, and the transaction rolls back.
    const opened = Promise.withResolvers<{
      readonly version: string;
      readonly rows: AsyncGenerator<ResultRow>;
    }>();
    const done: PromiseWithResolvers<void> = Promise.withResolvers();
    const stopped = new Error('The reader stopped before the last change');
    const transaction = this.#dataSource.transaction(
      async (snapshot) => {
        const version = await check(snapshot, table, since);
        opened.resolve({
          version,
          rows: readRows(snapshot, text, { p0: since.version }, read),
        });
        await done.promise;
      },
      { isolationLevel: 'snapshot', signal: read.signal },
    );
    // A transaction that fails before its rows fails the call.
    transaction.catch((error: unknown) => opened.reject(error));
    // The outcome of a read that reached its end, and of a read that its
    // signal stopped, went to the reader.
    let finished = false;
    const close = async () => {
      if (finished) return;
      done.reject(stopped);
      await transaction.catch((error: unknown) => {
        if (error !== stopped && error !== read.signal?.reason) throw error;
      });
    };
    const { version, rows } = await opened.promise;
    return new ChangeSet(
      Object.freeze({ version, generation: since.generation }),
      (async function* () {
        yield* decoded(rows);
        finished = true;
        done.resolve();
        await transaction;
      })(),
      close,
    );
  }

  // One query of the values of every table, by the table's quoted name.
  // These read the metadata of every table, so a schema lock on any table
  // blocks them. With a lock timeout, a query that waits longer for a lock
  // fails with SqlServerLockTimeoutError. Each query runs in sp_executesql,
  // and SQL Server restores a SET at the end of that scope, also when the
  // statement fails or is cancelled, so the lock timeout never stays on the
  // pooled connection.
  async #gauge(
    text: string,
    what: string,
    options: GaugeQuery | undefined,
  ): Promise<ReadonlyMap<string, string>> {
    const lockTimeout = options?.lockTimeout;
    const rows = await this.#dataSource.query(
      lockTimeout === undefined
        ? text
        : `SET LOCK_TIMEOUT ${milliseconds(lockTimeout)};${text}`,
      {},
      { signal: options?.signal },
    );
    return new Map(
      rows.map((row) => [
        cellText(row.table, 'table'),
        cellText(row.value, what),
      ]),
    );
  }

  async *#rows(
    table: SqlServerTable,
    text: string,
    parameters: readonly string[],
    read: SqlServerRead,
  ): AsyncGenerator<SqlServerRow> {
    const width = selection(table).length;
    for await (const row of readRows(
      this.#dataSource,
      text,
      Object.fromEntries(
        parameters.map((value, index) => [`p${index}`, value]),
      ),
      read,
    ))
      yield new SqlServerRow(
        table,
        decode(table.columns, positional(row, width)),
      );
  }
}

// Whether a position still reaches into the table's change history, from
// where the read runs; the current version when it does. Every parameter
// travels as text and the statement casts it. The CHANGETABLE that reads no
// row makes the server refuse a login without VIEW CHANGE TRACKING, which
// would otherwise read a minimum valid version of 0.
async function check(
  queryable: Pick<SqlServerQueryable, 'query'>,
  table: SqlServerTable,
  since: ChangePosition,
): Promise<string> {
  const [row = {}] = await queryable.query(
    `SELECT CONVERT(varchar(20), CHANGE_TRACKING_CURRENT_VERSION()) AS [current], CONVERT(varchar(20), CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID(@p0))) AS minimum, (SELECT COUNT(*) FROM (SELECT TOP (0) 1 AS one FROM CHANGETABLE(CHANGES ${table.quoted}, 0) AS ct) AS refused) AS probe, ${generationQuery} AS generation, (SELECT CONVERT(varchar(20), begin_version) FROM sys.change_tracking_tables WHERE object_id = OBJECT_ID(@p0)) AS [begin]`,
    { p0: table.quoted },
  );
  if (row.minimum === null || row.generation === null)
    throw new TypeError(`Change Tracking is off for ${table.quoted}`);
  const version = cellText(row.current, 'change tracking version');
  // A TRUNCATE moves begin_version to the current version. When the
  // generation began at the saved version, a truncate since moves it
  // nowhere, so such a position cannot show one.
  if (
    row.generation !== since.generation ||
    BigInt(since.version) <= BigInt(cellText(row.begin, 'begin version')) ||
    BigInt(since.version) <
      BigInt(cellText(row.minimum, 'minimum valid version')) ||
    BigInt(since.version) > BigInt(version)
  )
    throw new ChangeHistoryExpiredError(table.quoted, since.version);
  return version;
}

function trackingState(value: string): ChangeTracking {
  if (value === 'off' || value === 'readable' || value === 'denied')
    return value;
  throw new TypeError(`Unknown Change Tracking state ${value}`);
}

function milliseconds(lockTimeout: number): number {
  if (!Number.isSafeInteger(lockTimeout) || lockTimeout < 0)
    throw new TypeError(
      `A lock timeout is a whole number of milliseconds, not ${lockTimeout}`,
    );
  return lockTimeout;
}

function count(limit: number): number {
  if (!Number.isSafeInteger(limit) || limit < 1)
    throw new TypeError(`A page holds at least one row, not ${limit}`);
  return limit;
}

// A parameter as the column's type, by which a read compares the column.
function castTo(column: SqlServerColumn, parameter: string): string {
  const cast = column.codec.cast(parameter);
  if (cast === undefined)
    throw new TypeError(`A read cannot compare column ${column.name}`);
  return cast;
}

// The expressions that read every column exactly, in column order.
function selection(table: SqlServerTable): readonly string[] {
  return table.columns.flatMap((column) =>
    column.codec.select(`t.${column.quoted}`),
  );
}

// The expressions, each named by its position: a row names its values, and
// two that share a name would come back as one.
function named(expressions: readonly string[]): string {
  return expressions
    .map((expression, index) => `${expression} AS [c${index}]`)
    .join(', ');
}

// The values of a row of named expressions, in their order.
function positional(row: ResultRow, width: number): unknown[] {
  return Array.from({ length: width }, (_, index) => row[`c${index}`]);
}

// Each column's value from the expressions its codec selected.
function decode(
  columns: readonly SqlServerColumn[],
  values: readonly unknown[],
): SqlServerValue[] {
  let offset = 0;
  return columns.map(({ codec }) => {
    const width = codec.select('x').length;
    const value = codec.decode(values.slice(offset, offset + width));
    offset += width;
    return value;
  });
}

function groupBy(rows: readonly ResultRow[]): Map<number, ResultRow[]> {
  return Map.groupBy(rows, (row) => cellNumber(row.id, 'object_id'));
}
