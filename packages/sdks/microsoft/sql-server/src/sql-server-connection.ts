import { EventEmitter } from 'node:events';

import { Lock } from '@zukhruf/async';
import sql from 'mssql';
import {
  Connection,
  type ConnectionAuthentication,
  type ConnectionConfiguration,
  ConnectionError,
  Request,
  RequestError,
  TYPES,
} from 'tedious';

import { SqlServerUnavailableError } from './errors.ts';
import {
  type SqlServerRead,
  cancellable,
  connectionFailure,
  markBusyLogin,
} from './sql-server-request.ts';

// A parameter of a batch: text, which goes as nvarchar(max), a number, as
// bigint when it is a safe integer and as float otherwise, bytes, as
// varbinary(max), or null.
export type QueryParameter = string | number | Buffer | null;

// How long a session runs nothing before it runs SELECT 1. Azure SQL's
// gateway ends a session that runs nothing for a time: Microsoft documents 30
// minutes, and on 2026-11-22 a session from a Mac that ran nothing for 20
// minutes ended while one idle for 10 minutes did not, though the driver sends
// TCP keepalives every 30 seconds. A minute is ten times below the shortest
// limit seen.
const idleMs = 60_000;

// The names SQL Server gives the one column of a top-level FOR JSON and FOR
// XML result (mssql lib/tedious/request.js, JSON_COLUMN_ID and XML_COLUMN_ID).
const chunkedColumns = new Set([
  'JSON_F52E2B61-18A1-11d1-B105-00805F49916B',
  'XML_F52E2B61-18A1-11d1-B105-00805F49916B',
]);

// One value of a row, as tedious gives it when it does not key the row by
// column name (useColumnNames: false, its default).
type ColumnValue = {
  readonly metadata: { readonly colName: string };
  readonly value: unknown;
};

// One session of SQL Server: its #temp tables, its session context, its
// session locks and a transaction over several statements stay from the first
// statement to the last. The session is one tedious connection that the
// SqlServerConnection owns for its life, with no pool under it (ADR 0002):
// tedious never connects again, so a statement can run on no other session.
// A session that runs nothing for a minute on the clock of its owner runs
// SELECT 1, so a gateway that ends idle sessions keeps it while its owner
// holds it. When the server or the network ends the session, 'end' tells the
// owner, whose session state is gone, and each later statement fails.
export class SqlServerConnection
  extends EventEmitter<{ end: []; error: [Error] }>
  implements AsyncDisposable
{
  readonly #tedious: Connection;
  readonly #location: string;
  readonly #clock: SqlServerRead['clock'];
  // tedious runs one request at a time, so each batch waits in line for the
  // one before it, as it did for the one connection of a pool.
  readonly #lock = new Lock();
  // The batches that run or wait now, and the wait for the next SELECT 1
  // while none does.
  #running = 0;
  #idle: unknown;

  private constructor(
    tedious: Connection,
    location: string,
    clock: SqlServerRead['clock'],
  ) {
    super();
    this.#tedious = tedious;
    this.#location = location;
    this.#clock = clock;
    tedious.on('end', this.#end);
    // A socket error (ESOCKET) also fails the statement that runs, and ends
    // the session. Any other error goes to an owner that listens for it.
    tedious.on('error', (error) => {
      if (
        !(error instanceof ConnectionError && error.code === 'ESOCKET') &&
        this.listenerCount('error') > 0
      )
        this.emit('error', error);
    });
  }

  // Logs in once, on the connection that the session keeps. A session that
  // runs nothing for a minute after the login runs SELECT 1, as it does after
  // a statement.
  static async open(
    config: sql.config,
    location: string,
    clock: SqlServerRead['clock'],
  ): Promise<SqlServerConnection> {
    const tedious = new Connection(tediousConfig(config));
    markBusyLogin(tedious);
    const connection = new SqlServerConnection(tedious, location, clock);
    const failed = await new Promise<Error | undefined>((resolve) =>
      tedious.connect(resolve),
    );
    // Wrapped as mssql wraps the failed login of a pooled connection
    // (lib/tedious/connection-pool.js, _poolCreate), so connectionFailure
    // reads both alike.
    if (failed !== undefined)
      throw connectionFailure(location, new sql.ConnectionError(failed));
    connection.#rest();
    return connection;
  }

  // Runs one batch, and gives the rows of each of its result sets in order.
  // A batch with parameters runs through sp_executesql, which must end with
  // the transaction count it began with and drops each #temp table it makes at
  // its end; a batch with none runs as it is, so it can begin or end a
  // transaction, or make a #temp table that the session keeps. The signal
  // cancels the batch, and the session is free for the next batch.
  async query(
    text: string,
    parameters: Readonly<Record<string, QueryParameter>> = {},
    options?: { readonly signal?: AbortSignal },
  ): Promise<Record<string, unknown>[]> {
    const signal = options?.signal;
    signal?.throwIfAborted();
    this.#clock.clearTimeout(this.#idle);
    this.#running++;
    try {
      return await this.#lock.run(
        () =>
          cancellable(this.#tedious, this.#location, signal, () =>
            this.#run(text, parameters),
          ),
        { signal },
      );
    } finally {
      this.#running--;
      if (this.#running === 0 && !this.#tedious.closed) this.#rest();
    }
  }

  // Runs SELECT 1 once the session runs nothing for a minute.
  #rest(): void {
    this.#idle = this.#clock.setTimeout(() => void this.#beat(), idleMs);
  }

  #run(
    text: string,
    parameters: Readonly<Record<string, QueryParameter>>,
  ): Promise<Record<string, unknown>[]> {
    const { promise, resolve, reject } =
      Promise.withResolvers<Record<string, unknown>[]>();
    const rows: Record<string, unknown>[] = [];
    const request = new Request(text, (error) => {
      if (error === null || error === undefined) resolve(rows);
      // tedious takes a request only while it is logged in, so a statement
      // after the end of the session fails before it is sent.
      else if (error instanceof RequestError && error.code === 'EINVALIDSTATE')
        reject(
          new SqlServerUnavailableError(
            this.#location,
            new Error('The session of this connection ended', { cause: error }),
          ),
        );
      else reject(requestError(error));
    });
    // The server sends a top-level FOR JSON or FOR XML result as rows of one
    // column, each a chunk of about 2033 characters, and mssql joins them into
    // one row once the result ends, also when it has no chunk
    // (lib/tedious/request.js, the columnMetadata, row and done handlers).
    let chunked:
      { readonly name: string; readonly chunks: unknown[] } | undefined;
    request.on('columnMetadata', (metadata) => {
      const [only, ...others] = Object.values(metadata);
      chunked =
        only !== undefined &&
        others.length === 0 &&
        chunkedColumns.has(only.colName)
          ? { name: only.colName, chunks: [] }
          : undefined;
    });
    request.on('row', (columns: readonly ColumnValue[]) => {
      if (chunked === undefined) rows.push(record(columns));
      else chunked.chunks.push(columns[0]?.value);
    });
    const done = () => {
      if (chunked !== undefined)
        rows.push({ [chunked.name]: chunked.chunks.join('') });
      chunked = undefined;
    };
    request.on('doneInProc', done);
    request.on('done', done);
    const named = Object.entries(parameters);
    for (const [name, value] of named)
      if (typeof value === 'string' || value === null)
        request.addParameter(name, TYPES.NVarChar, value, { length: sql.MAX });
      else if (typeof value === 'number')
        request.addParameter(
          name,
          Number.isSafeInteger(value) ? TYPES.BigInt : TYPES.Float,
          value,
        );
      else
        request.addParameter(name, TYPES.VarBinary, value, { length: sql.MAX });
    if (named.length === 0) this.#tedious.execSqlBatch(request);
    else this.#tedious.execSql(request);
    return promise;
  }

  async #beat(): Promise<void> {
    try {
      await this.query('SELECT 1');
    } catch (error) {
      // A beat that fails because the session ended needs nothing more: 'end'
      // tells the owner, or the owner disposed the connection. Any other
      // failure goes to an owner that listens for 'error', as the
      // connection's own error does.
      if (
        !this.#tedious.closed &&
        Error.isError(error) &&
        this.listenerCount('error') > 0
      )
        this.emit('error', error);
    }
  }

  // The server or the network ended the session: tedious ends a connection
  // once, and never connects it again.
  readonly #end = (): void => {
    this.#clock.clearTimeout(this.#idle);
    this.emit('end');
  };

  // Ends the session for its owner, who needs no 'end'.
  close(): void {
    this.#tedious.off('end', this.#end);
    this.#clock.clearTimeout(this.#idle);
    this.#tedious.close();
  }

  // tedious destroys the socket as it closes, so nothing is left to wait for.
  [Symbol.asyncDispose](): Promise<void> {
    this.close();
    return Promise.resolve();
  }
}

// The keys that mssql's connection string parser sets outside the type of
// sql.config (mssql 12.7.4, lib/base/connection-pool.js,
// _parseConnectionString and _parseAuthenticationType): the sign-in that an
// Authentication key names, and the values of the keys that sign-in reads.
type ConnectionStringLogin = {
  readonly authentication_type?:
    | 'default'
    | 'ntlm'
    | 'azure-active-directory-access-token'
    | 'azure-active-directory-service-principal-secret'
    | 'azure-active-directory-msi-app-service'
    | 'azure-active-directory-msi-vm'
    | 'azure-active-directory-default'
    | 'azure-active-directory-password';
  readonly clientId?: string;
  readonly clientSecret?: string;
  readonly tenantId?: string;
  readonly token?: string;
};

// The login of the session, as mssql 12.7.4 gives tedious the login of a
// pooled connection: the named instance of a server written host\instance
// (lib/base/connection-pool.js, the constructor), then
// lib/tedious/connection-pool.js, ConnectionPool._config. Left out, because
// tedious gives the same for every config the SDK builds: the defaults of
// encrypt, trustServerCertificate, tdsVersion, rowCollectionOnDone,
// rowCollectionOnRequestCompletion and useColumnNames, and the 15 s time
// limits (tedious 20.4.4, lib/connection.js, the defaults of config.options);
// the top-level encrypt, trustServerCertificate, timeout and debug, which
// neither sql.config nor the parser carries (debug only logs); and
// msiEndpoint and msiSecret, which tedious does not read.
function tediousConfig(
  config: sql.config & ConnectionStringLogin,
): ConnectionConfiguration {
  const named = /^(.*)\\(.*)$/.exec(config.server);
  const instanceName = named?.[2] ?? config.options?.instanceName;
  const requestTimeout =
    config.options?.requestTimeout ?? config.requestTimeout;
  return {
    server: named?.[1] ?? config.server,
    authentication: config.authentication ?? authentication(config),
    options: {
      ...config.options,
      instanceName,
      database: config.options?.database || config.database,
      // tedious finds the port of a named instance itself, and refuses both.
      port: instanceName ? undefined : config.options?.port || config.port,
      connectTimeout:
        config.options?.connectTimeout ?? config.connectionTimeout,
      requestTimeout:
        requestTimeout === undefined || Number.isNaN(requestTimeout)
          ? undefined
          : requestTimeout === Infinity || requestTimeout < 0
            ? 0
            : requestTimeout,
      appName: config.options?.appName || 'node-mssql',
    },
  };
}

// The sign-in of ConnectionPool._config: NTLM when the config has a domain,
// else the one that the connection string names, else SQL Server's own. tedious
// keeps only the options of its type. A value that the type of tedious needs
// and the config lacks fails as tedious fails it (lib/connection.js, the checks
// of config.authentication.options); tedious lets the user and password of
// ntlm and azure-active-directory-password, and the tenant of the latter, be
// absent, where this fails first.
function authentication(
  config: sql.config & ConnectionStringLogin,
): ConnectionAuthentication {
  const type =
    config.domain === undefined
      ? (config.authentication_type ?? 'default')
      : 'ntlm';
  switch (type) {
    case 'default':
      return {
        type,
        options: { userName: config.user, password: config.password },
      };
    case 'ntlm':
      return {
        type,
        options: {
          userName: needed('userName', config.user),
          password: needed('password', config.password),
          domain: needed('domain', config.domain),
        },
      };
    case 'azure-active-directory-access-token':
      return { type, options: { token: needed('token', config.token) } };
    case 'azure-active-directory-service-principal-secret':
      return {
        type,
        options: {
          clientId: needed('clientId', config.clientId),
          clientSecret: needed('clientSecret', config.clientSecret),
          tenantId: needed('tenantId', config.tenantId),
        },
      };
    case 'azure-active-directory-msi-app-service':
    case 'azure-active-directory-msi-vm':
    case 'azure-active-directory-default':
      return { type, options: { clientId: config.clientId } };
    case 'azure-active-directory-password':
      return {
        type,
        options: {
          userName: needed('userName', config.user),
          password: needed('password', config.password),
          clientId: needed('clientId', config.clientId),
          tenantId: needed('tenantId', config.tenantId),
        },
      };
  }
}

function needed(name: string, value: string | undefined): string {
  if (value === undefined)
    throw new TypeError(
      `The "config.authentication.options.${name}" property must be of type string.`,
    );
  return value;
}

// A failed batch as the RequestError that mssql gives the SDK's other reads,
// built as mssql builds it from tedious (lib/tedious/request.js, handleError
// and done): an error of the server keeps its number, class and state, an
// error of the driver keeps its code, and a batch that raised several errors
// fails with the last (tedious gives them as an AggregateError,
// lib/token/handler.js).
function requestError(error: Error): sql.RequestError {
  const last: Error =
    error instanceof AggregateError ? error.errors.at(-1) : error;
  return new sql.RequestError(
    Object.assign(new Error(last.message), {
      code: 'code' in last ? last.code : undefined,
      info: last,
    }),
    'EREQUEST',
  );
}

// A row as mssql gives it: each value under the name of its column, and the
// values of the columns that share a name in one list, in their order
// (lib/tedious/request.js, the row handler).
function record(columns: readonly ColumnValue[]): Record<string, unknown> {
  const row: Record<string, unknown> = {};
  for (const { metadata, value } of columns) {
    const kept = row[metadata.colName];
    row[metadata.colName] =
      kept === undefined
        ? value
        : Array.isArray(kept)
          ? [...kept, value]
          : [kept, value];
  }
  return row;
}
