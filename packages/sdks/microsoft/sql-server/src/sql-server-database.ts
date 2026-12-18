import {
  MssqlDataSource,
  type SqlServerConnectionStringOptions,
  type SqlServerDataSourceOptions,
} from '@zukhruf/sql/mssql';
import mssql from 'mssql';

import { cellNumber, cellText } from './cells.ts';
import { SqlServerVersionError } from './errors.ts';
import { SqlServerSession } from './sql-server-session.ts';

// One database on a SQL Server, named by its parts or by an ADO.NET
// connection string (Server=host,port;Database=name;User Id=...;Password=...),
// the form SQL Server's own tools print, which SqlServerDataSource reads. A
// connection string cuts a value at its first ';' and drops its braces, so a
// password that holds them reaches the server whole only through the parts.
export class SqlServerDatabase {
  // The database that the address names: the database of the parts, or the
  // Database (Initial Catalog) of a connection string, as mssql reads it. A
  // connection string that names none reaches the login's default database,
  // which only the server tells (SqlServerSession.name).
  readonly name: string | undefined;
  readonly #connection:
    SqlServerDataSourceOptions | SqlServerConnectionStringOptions;

  constructor(
    named:
      | string
      | {
          server: string;
          port?: number;
          database: string;
          user: string;
          password: string;
          // For a server whose certificate no authority signed, such as SQL
          // Server in Docker.
          trustServerCertificate?: boolean;
        },
  ) {
    // The pool keeps an idle connection for 5 minutes, so a session that runs
    // a query every 30 seconds, as a watch checks, logs in only once. A probe
    // saw Azure SQL's gateway keep a session idle for 10 minutes and end one
    // idle for 20 (ADR 0001).
    const pool = { min: 0, max: 4, idleTimeoutMillis: 5 * 60_000 };
    this.name =
      typeof named === 'string'
        ? mssql.ConnectionPool.parseConnectionString(named).database
        : named.database;
    this.#connection =
      typeof named === 'string'
        ? { connectionString: named, pool }
        : {
            server: named.server,
            port: named.port,
            database: named.database,
            user: named.user,
            password: named.password,
            options: { trustServerCertificate: named.trustServerCertificate },
            pool,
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
