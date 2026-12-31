import type { TokenCredential } from '@azure/core-auth';
import {
  MssqlDataSource,
  type SqlServerDataSourceOptions,
} from '@zukhruf/sql/mssql';

import { cellNumber, cellText } from './cells.ts';
import { SqlServerVersionError } from './errors.ts';
import { SqlServerSession } from './sql-server-session.ts';

export type SqlServerLogin = {
  server: string;
  port?: number;
  database: string;
  // For a server whose certificate no authority signed, such as SQL Server
  // in Docker.
  trustServerCertificate?: boolean;
  signIn:
    | { kind: 'password'; user: string; password: string }
    | { kind: 'credential'; credential: TokenCredential };
};

// One database on a SQL Server, at the address that the parts of a login give.
export class SqlServerDatabase {
  // The database that the address names, with no I/O. The server can spell it
  // in another letter case, which SqlServerSession.name gives.
  readonly name: string;
  readonly #connection: SqlServerDataSourceOptions;

  constructor({
    server,
    port,
    database,
    trustServerCertificate,
    signIn,
  }: SqlServerLogin) {
    this.name = database;
    this.#connection = {
      server,
      port,
      database,
      ...(signIn.kind === 'password'
        ? { user: signIn.user, password: signIn.password }
        : {
            authentication: {
              type: 'token-credential',
              options: { credential: signIn.credential },
            },
          }),
      options: { trustServerCertificate },
      // The pool keeps an idle connection for 5 minutes, so a session that runs
      // a query every 30 seconds, as a watch checks, logs in only once. A probe
      // saw Azure SQL's gateway keep a session idle for 10 minutes and end one
      // idle for 20 (ADR 0001).
      pool: { min: 0, max: 4, idleTimeoutMillis: 5 * 60_000 },
    };
    Object.freeze(this);
  }

  // A data source of the database, for work that writes it. Dispose it to
  // close its connections.
  dataSource(): MssqlDataSource {
    return new MssqlDataSource(this.#connection);
  }

  // The signal cancels the query that opens the session, and an aborted open
  // closes what it opened.
  async open(options?: {
    readonly signal?: AbortSignal;
  }): Promise<SqlServerSession> {
    const dataSource = this.dataSource();
    try {
      const [row = {}] = await dataSource.query(
        `SELECT CAST(SERVERPROPERTY('EngineEdition') AS int) AS edition, CAST(SERVERPROPERTY('ProductMajorVersion') AS int) AS major, CAST(snapshot_isolation_state AS int) AS snapshot, DB_NAME() AS name FROM sys.databases WHERE database_id = DB_ID()`,
        {},
        { signal: options?.signal },
      );
      const name = cellText(row.name, 'DB_NAME');
      const version = cellNumber(row.major, 'ProductMajorVersion');
      // Azure SQL Database (5) and Managed Instance (8) report version 12
      // but run the current engine.
      if (row.edition !== 5 && row.edition !== 8 && version < 13)
        throw new SqlServerVersionError(name, version);
      return new SqlServerSession(dataSource, name, row.snapshot === 1);
    } catch (error) {
      await dataSource[Symbol.asyncDispose]();
      throw error;
    }
  }
}
