import { Lock } from '@zukhruf/async';
import type { MssqlDataSource } from '@zukhruf/sql/mssql';
import type { SqlServerParameters, SqlServerRow } from '@zukhruf/sql/sqlserver';

import { DatabaseFiles, type FailureType } from '@eltjs/elt';
import type { SqlServerDatabase } from '@eltjs/sdk-microsoft-sql-server';

import { failureType } from './sql-server-failure-type.ts';
import { filesTable as table, warehouse } from './sql-server-warehouse.ts';

// Each parameter is an nvarchar, so each is cast to the type of its column,
// which the key can seek (ADR 0015).
const scope = 'CAST(@scope AS char(64))';
const name = (parameter: string) => `CAST(@${parameter} AS varchar(128))`;

// The files of a copy in the database of its destination, in
// _warehouse._elt_files, which readers of marts do not see.
export class SqlServerFiles extends DatabaseFiles<MssqlDataSource> {
  override readonly identity = JSON.stringify({ type: 'sql-server-files' });
  readonly #database: SqlServerDatabase;
  // The storage sends its statements one at a time, so 200 saves at once
  // hold one connection of its data source, not one connection for each
  // save up to the size of its pool.
  readonly #statements = new Lock();

  constructor(database: SqlServerDatabase) {
    super('_warehouse._elt_files');
    this.#database = database;
    Object.freeze(this);
  }

  // The host applied the warehouse, which holds the table; the storage only
  // checks it.
  // Runs the statement when the statements before it have settled, unless
  // signal aborts first; an abort while it runs cancels it.
  #query(
    dataSource: MssqlDataSource,
    text: string,
    parameters: SqlServerParameters,
    signal: AbortSignal | undefined,
  ): Promise<readonly SqlServerRow[]> {
    return this.#statements.run(
      () => dataSource.query(text, parameters, { signal }),
      { signal },
    );
  }

  protected override async connect(
    signal: AbortSignal,
  ): Promise<MssqlDataSource> {
    const dataSource = this.#database.dataSource();
    try {
      await warehouse.check(dataSource, { signal });
      return dataSource;
    } catch (error) {
      await dataSource[Symbol.asyncDispose]();
      throw error;
    }
  }

  // The check holds the key range that it reads until the insert ends
  // (UPDLOCK, HOLDLOCK), so a save of the same file on another session waits,
  // then finds the file, and does not fail on the key. The chunk travels as
  // base64 in one JSON parameter, as write sends it.
  protected override async insert(
    connection: MssqlDataSource,
    key: string,
    file: string,
    bytes: Uint8Array,
    signal: AbortSignal,
  ): Promise<void> {
    await this.#query(
      connection,
      `INSERT INTO ${table} ([scope], [name], [n], [bytes]) SELECT ${scope}, ${name('name')}, 0, BASE64_DECODE(j.[b]) FROM OPENJSON(@chunk) WITH ([b] varchar(max) '$.b') AS j WHERE NOT EXISTS (SELECT 1 FROM ${table} WITH (UPDLOCK, HOLDLOCK) WHERE [scope] = ${scope} AND [name] = ${name('name')} AND [n] = 0)`,
      {
        scope: key,
        name: file,
        chunk: JSON.stringify({ b: bytes.toBase64() }),
      },
      signal,
    );
  }

  // The chunk travels as base64 in one JSON parameter, which OPENJSON reads
  // as varchar: BASE64_DECODE takes no nvarchar (ADR 0011).
  protected override async write(
    connection: MssqlDataSource,
    key: string,
    file: string,
    n: number,
    bytes: Uint8Array,
    signal: AbortSignal,
  ): Promise<void> {
    await this.#query(
      connection,
      `INSERT INTO ${table} ([scope], [name], [n], [bytes]) SELECT ${scope}, ${name('name')}, j.[n], BASE64_DECODE(j.[b]) FROM OPENJSON(@chunk) WITH ([n] bigint '$.n', [b] varchar(max) '$.b') AS j`,
      {
        scope: key,
        name: file,
        chunk: JSON.stringify({ n, b: bytes.toBase64() }),
      },
      signal,
    );
  }

  protected override async rename(
    connection: MssqlDataSource,
    key: string,
    from: string,
    to: string,
    signal: AbortSignal,
  ): Promise<void> {
    await this.#query(
      connection,
      `UPDATE ${table} SET [name] = ${name('to')} WHERE [scope] = ${scope} AND [name] = ${name('from')} AND NOT EXISTS (SELECT 1 FROM ${table} WHERE [scope] = ${scope} AND [name] = ${name('to')})`,
      { scope: key, from, to },
      signal,
    );
  }

  protected override async remove(
    connection: MssqlDataSource,
    key: string,
    names: readonly string[],
    signal: AbortSignal | undefined,
  ): Promise<void> {
    await this.#query(
      connection,
      `DELETE FROM ${table} WHERE [scope] = ${scope} AND [name] IN (SELECT CAST([value] AS varchar(128)) FROM OPENJSON(@names))`,
      { scope: key, names: JSON.stringify(names) },
      signal,
    );
  }

  protected override async names(
    connection: MssqlDataSource,
    key: string,
    signal: AbortSignal | undefined,
  ): Promise<readonly string[]> {
    return (
      await this.#query(
        connection,
        `SELECT DISTINCT [name] FROM ${table} WHERE [scope] = ${scope}`,
        { scope: key },
        signal,
      )
    ).map((row) => String(row.name));
  }

  protected override async read(
    connection: MssqlDataSource,
    key: string,
    file: string,
    n: number,
    length: number,
    signal: AbortSignal | undefined,
  ): Promise<Uint8Array | undefined> {
    const [row] = await this.#query(
      connection,
      `SELECT SUBSTRING([bytes], 1, CAST(@length AS int)) AS [bytes] FROM ${table} WHERE [scope] = ${scope} AND [name] = ${name('name')} AND [n] = CAST(@n AS bigint)`,
      { scope: key, name: file, n: String(n), length: String(length) },
      signal,
    );
    if (row === undefined) return undefined;
    if (!(row.bytes instanceof Uint8Array))
      throw new TypeError(`Chunk ${n} of stored file ${file} is not VARBINARY`);
    return row.bytes;
  }

  override failureType(error: unknown): FailureType {
    return failureType(error);
  }
}
