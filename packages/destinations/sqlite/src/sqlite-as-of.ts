import { type DatabaseSync, type SQLInputValue, constants } from 'node:sqlite';

import { quoteIdentifier } from '@zukhruf/sql/sqlite';
import {
  SQLITE_ERROR,
  UnavailableError,
  open,
  sqliteResultCode,
} from '@zukhruf/sqlite-open';

import {
  type Position,
  parsePosition,
  readingExpiry,
  readingNumber,
  staleness,
} from '@eltjs/elt';

import { busyTimeout } from './busy-timeout.ts';
import {
  identifiers,
  internalColumns,
  rawTable,
} from './sqlite-identifiers.ts';
import { committedAt, readNumbering, sqliteFile } from './sqlite-loads.ts';
import {
  attempts,
  connectionStreams,
  coverage,
  derivedStatus,
  histories,
  streamUpstreams,
} from './sqlite-warehouse.ts';

// A table that keeps row versions, with its history and the view that readers
// query it through, or null while it has none.
type Versioned = {
  readonly target: string;
  readonly history: string;
  readonly reader: string | null;
};

// The views give text for each argument that is one.
const argumentText = (value: SQLInputValue) =>
  ArrayBuffer.isView(value) ? 'a blob' : String(value);

/**
 * The SQL functions that views of a position call to fail, by name: a host
 * registers each one on the connection that reads the views, as
 * `database.function(name, implementation)`. `_elt_unversioned` refuses a
 * read of what keeps no row versions; `_elt_readable` refuses a read of a
 * position that the attached file no longer reads exactly.
 */
export const asOfFunctions = {
  _elt_unversioned(reason: SQLInputValue): never {
    throw new Error(argumentText(reason));
  },
  // The guard knows the epoch, min_valid and expired_by of the file only: a
  // file made again has another epoch.
  _elt_readable(
    schema: SQLInputValue,
    position: SQLInputValue,
    epoch: SQLInputValue,
    minValid: SQLInputValue,
    expiredBy: SQLInputValue,
  ): 1 {
    const asked = parsePosition(argumentText(position), sqliteFile);
    const expired = staleness(
      {
        epoch: argumentText(epoch),
        minValid: Number(minValid),
        expiredBy:
          expiredBy === 'retention' || expiredBy === 'clear' ? expiredBy : null,
      },
      asked,
      sqliteFile,
    );
    if (expired === undefined) return 1;
    throw new Error(
      `${expired} (the file attached as ${argumentText(schema)})`,
    );
  },
};

/**
 * The SQLite file as of one position: `sql` reads in one read transaction,
 * and sees each target as it was at that position. Dispose it to close it.
 */
export type SQLiteReading = {
  readonly sql: DatabaseSync;
  readonly position: string;
  // When the commit of the position was made.
  readonly at: Temporal.Instant;
} & Disposable;

// A reader of the file, or null while no file is at the path.
export function reader(path: string): DatabaseSync | null {
  try {
    return open(path, { readOnly: true, timeout: busyTimeout });
  } catch (error) {
    if (error instanceof UnavailableError) return null;
    throw error;
  }
}

// Reads the file as of the position, or as of its newest position. One read
// transaction holds the snapshot that the numbering and every later read
// see, so a commit after the reading begins shows in none of them.
export function readAsOf(
  path: string,
  position: string | undefined,
): SQLiteReading | { readonly expired: string } {
  const asked =
    position === undefined ? undefined : parsePosition(position, sqliteFile);
  const database = reader(path);
  if (database === null) return { expired: `No load has committed to ${path}` };
  using stack = new DisposableStack();
  stack.use(database);
  database.exec('BEGIN');
  const read = readingNumber(readNumbering(database), asked, sqliteFile, path);
  if ('expired' in read) return read;
  const { epoch, number, settled } = read;
  const at = committedAt(database, number);
  if (at === undefined)
    return {
      expired: `Position ${epoch}:${number} names no commit of ${path}`,
    };
  shadow(database, number, number < settled);
  stack.move();
  return {
    sql: database,
    position: `${epoch}:${number}`,
    at: Temporal.Instant.from(at),
    [Symbol.dispose]: () => database.close(),
  };
}

// Shadows, for this connection, each target with a TEMP view of what it
// showed as of commit number, with the columns a reader sees, so a reading
// shows the same columns at each position. Before the newest commit, each
// other name a reader queries is shadowed too. A TEMP view takes the place of
// a table or view of main for an unqualified name, and SQLite resolves the
// names of a view when it is read, so the views can be made in any order.
function shadow(database: DatabaseSync, number: number, past: boolean): void {
  const targets = versioned(database, 'main');
  for (const version of targets)
    database.exec(
      `CREATE TEMP VIEW ${quoteIdentifier(version.target)} AS ${selectAsOf(database, version, number, 'main')}`,
    );
  // At the newest commit, the views and the sync history read the file as
  // it is.
  if (!past) return;
  database.function('_elt_unversioned', (reason) =>
    asOfFunctions._elt_unversioned(reason),
  );
  for (const view of syncHistoryViews(database, 'main', (table) => table))
    database.exec(view);
  const views = storedViews(database, 'main');
  for (const { sql } of views)
    database.exec(sql.replace(/^CREATE VIEW /, 'CREATE TEMP VIEW '));
  refuseQualified(
    database,
    views.map(({ name }) => name),
    new Set(targets.map(({ target }) => identifiers.key(target))),
  );
}

/**
 * The SELECT that reads one target of the file as of a position, by the name
 * of its reader view, such as `prices`, for a reader that copies the target,
 * such as into a database of its own: the current rows of its raw table that
 * the commit of the position had made, and the history rows that it had made
 * and a later commit replaced, with the columns of the stream and
 * `loaded_at`, or of a computed dataset, and none of the internal columns
 * that only the destination reads. `schema` names the file where
 * `database` attached it, main by default. Run the SELECT in the read
 * transaction that this checks the position in, since a later commit can
 * expire the position. A position of another epoch, past the newest commit,
 * or older than the retention, is expired.
 */
export function asOfSelect(
  database: DatabaseSync,
  name: string,
  position: string,
  { schema = 'main' }: { readonly schema?: string } = {},
): string | { readonly expired: string } {
  const asked = readable(database, position, schema);
  if ('expired' in asked) return asked;
  const raw = identifiers.key(rawTable(name));
  const version = versioned(database, schema).find(
    (version) => identifiers.key(version.target) === raw,
  );
  if (version === undefined)
    throw new TypeError(
      `${quoteIdentifier(name)} is not a target of ${schema}`,
    );
  return selectAsOf(database, version, asked.number, schema);
}

// The position, when the file attached as schema reads it now.
export function readable(
  database: DatabaseSync,
  position: string,
  schema: string,
): Position | { readonly expired: string } {
  const asked = parsePosition(position, sqliteFile);
  const expired = readingExpiry(
    readNumbering(database, schema),
    asked,
    sqliteFile,
    schema === 'main' ? 'the file' : `the file attached as ${schema}`,
  );
  if (expired !== undefined) return { expired };
  return asked;
}

// A target as of commit number: its current rows that the commit had made,
// and the history rows that the commit had made and a later commit replaced,
// with the columns a reader sees: those of its reader view, so neither the
// internal ones nor one that the stream no longer has. A target without a
// reader view shows each column but the internal ones. A column
// that the history lacks reads as NULL there. A guarded select is for a view
// that outlives the read transaction: each read first checks, in the same
// statement, that the file still reads the position exactly.
export function selectAsOf(
  database: DatabaseSync,
  { target, history, reader }: Versioned,
  number: number,
  schema: string,
  guard?: Position,
): string {
  const columns = columnsOf(
    database,
    quoteIdentifier(reader ?? target),
    schema,
  ).filter((column) => !internalColumns.includes(identifiers.key(column)));
  const kept = new Set(
    columnsOf(database, quoteIdentifier(history), schema).map((column) =>
      identifiers.key(column),
    ),
  );
  const current = columns
    .map((column) => `"r".${quoteIdentifier(column)}`)
    .join(', ');
  const replaced = columns
    .map((column) =>
      kept.has(identifiers.key(column))
        ? `"r".${quoteIdentifier(column)}`
        : `NULL AS ${quoteIdentifier(column)}`,
    )
    .join(', ');
  const file = quoteIdentifier(schema);
  // The guard is the outer loop of a CROSS JOIN, which SQLite keeps in
  // place, so it runs once and also when the target holds no row.
  const from =
    guard === undefined
      ? (table: string) => `FROM ${file}.${quoteIdentifier(table)} AS "r" WHERE`
      : (table: string) =>
          `FROM ${file}."_elt_epoch" AS "e" CROSS JOIN ${file}.${quoteIdentifier(table)} AS "r" WHERE "_elt_readable"(${literal(schema)}, ${literal(`${guard.epoch}:${guard.number}`)}, "e"."epoch", "e"."min_valid", "e"."expired_by") AND`;
  return `SELECT ${current} ${from(target)} "r"."committed_in" <= ${number} UNION ALL SELECT ${replaced} ${from(history)} "r"."committed_in" <= ${number} AND "r"."replaced_in" > ${number}`;
}

export const literal = (text: string) => `'${text.replaceAll("'", "''")}'`;

// The tables of the sync history, unquoted.
export const syncHistoryTables = [
  attempts,
  coverage,
  streamUpstreams,
  connectionStreams,
  derivedStatus,
].map((table) => table.slice(1, -1));

// The sync history keeps no versions, so each of its tables of schema reads
// as a TEMP view, named by name, that fails, and so does each view over them.
export function syncHistoryViews(
  database: DatabaseSync,
  schema: string,
  name: (table: string) => string,
): string[] {
  return syncHistoryTables.flatMap((table) => {
    const columns = columnsOf(database, quoteIdentifier(table), schema);
    return columns.length === 0
      ? []
      : [
          `CREATE TEMP VIEW ${quoteIdentifier(name(table))} AS SELECT ${columns.map((column) => `NULL AS ${quoteIdentifier(column)}`).join(', ')} WHERE "_elt_unversioned"('The sync history cannot be read as of a position: it keeps no row versions')`,
        ];
  });
}

export function storedViews(
  database: DatabaseSync,
  schema: string,
): { readonly name: string; readonly sql: string }[] {
  return database
    .prepare(
      String.raw`SELECT "name", "sql" FROM ${quoteIdentifier(schema)}.sqlite_schema WHERE "type" = 'view' AND "name" NOT LIKE 'sqlite\_%' ESCAPE '\'`,
    )
    .all()
    .map(({ name, sql }) => ({ name: String(name), sql: String(sql) }));
}

// Refuses a stored view that reads a versioned target as main."target",
// itself or through a view of main such as a reader view: the name skips the
// TEMP view, so the view would show the target as it is now. SQLite tells
// which table a statement reads in which schema while it prepares it, so each
// stored view is prepared once with an authorizer that watches, and the view
// prepared is the one that names main.
function refuseQualified(
  database: DatabaseSync,
  views: readonly string[],
  targets: ReadonlySet<string>,
): void {
  let found: string | undefined;
  // The TEMP view of a target reads main."target" under the target's name.
  database.setAuthorizer((action, table, _column, schema, view) => {
    if (
      action === constants.SQLITE_READ &&
      schema === 'main' &&
      table !== null &&
      targets.has(identifiers.key(table)) &&
      identifiers.key(view ?? '') !== identifiers.key(table)
    )
      found ??= table;
    return constants.SQLITE_OK;
  });
  try {
    for (const view of views) {
      try {
        database.prepare(`SELECT * FROM temp.${quoteIdentifier(view)}`);
      } catch (error) {
        // A view that fails to prepare fails when it is read, too.
        if (sqliteResultCode(error)?.code !== SQLITE_ERROR) throw error;
      }
      if (found !== undefined)
        throw new TypeError(
          `View ${quoteIdentifier(view)} reads ${quoteIdentifier(found)} through main, which shows it as it is now, not as of a position; name the relations without main.`,
        );
    }
  } finally {
    database.setAuthorizer(null);
  }
}

// Each target with its history, as the file attached as schema records them,
// and its reader view.
export function versioned(database: DatabaseSync, schema: string): Versioned[] {
  const file = quoteIdentifier(schema);
  if (
    database
      .prepare(
        `SELECT 1 FROM ${file}.sqlite_schema WHERE "type" = 'table' AND "name" = ?`,
      )
      .get(histories) === undefined
  )
    return [];
  const readers = new Map(
    storedViews(database, schema).map(({ name }) => [
      identifiers.key(rawTable(name)),
      name,
    ]),
  );
  return database
    .prepare(
      `SELECT t."name" AS "target", h."history" FROM ${file}.${quoteIdentifier(histories)} AS h JOIN ${file}.sqlite_schema AS t ON t."type" = 'table' AND lower(t."name") = h."target" JOIN ${file}.sqlite_schema AS k ON k."type" = 'table' AND k."name" = h."history"`,
    )
    .all()
    .map(({ target, history }) => ({
      target: String(target),
      history: String(history),
      reader: readers.get(identifiers.key(String(target))) ?? null,
    }));
}

// The columns of a table of schema, named as SQL quotes it.
export function columnsOf(
  database: DatabaseSync,
  table: string,
  schema = 'main',
): string[] {
  return database
    .prepare(`PRAGMA ${quoteIdentifier(schema)}.table_info(${table})`)
    .all()
    .map(({ name }) => String(name));
}
