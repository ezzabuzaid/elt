import type { SqlServerSession } from '@zukhruf/checkpoint/sqlserver';

import type {
  QueryParameter,
  SqlServerConnection,
} from '@eltjs/sdk-microsoft-sql-server';

import { transaction } from './sql-server-connection.ts';

// The session of the checkpoint store of @zukhruf/checkpoint on one
// connection of the destination. transaction runs the store's transaction on
// that connection, as a load commits, so the work inside it, a stage's merge
// among it, runs on the connection that holds the load's #temp stages.
export function checkpointSession(
  connection: SqlServerConnection,
  transaction: (work: () => Promise<void>) => Promise<void>,
): SqlServerSession {
  const inner: SqlServerSession = {
    query: (text, parameters, options) =>
      connection.query(text, queryParameters(parameters), options),
    transaction: (nested) => nested(inner),
  };
  return {
    query: inner.query,
    transaction: (work) => transaction(() => work(inner)),
  };
}

// The session of @zukhruf/checkpoint and @zukhruf/schema-drift (one shape) on
// a connection that the host holds, each transaction its own on that
// connection, such as a host's session to apply checkpointTables, or the
// checkpoint store of checkpoints().
export function sqlServerSession(
  connection: SqlServerConnection,
): SqlServerSession {
  return checkpointSession(connection, (work) => transaction(connection, work));
}

// The store and the declaration send text, numbers, bytes and null.
function queryParameters(
  parameters: Readonly<Record<string, unknown>>,
): Record<string, QueryParameter> {
  return Object.fromEntries(
    Object.entries(parameters).map(([name, value]) => {
      if (
        value === null ||
        typeof value === 'string' ||
        typeof value === 'number' ||
        Buffer.isBuffer(value)
      )
        return [name, value];
      throw new TypeError(`The session was sent a ${typeof value} parameter`);
    }),
  );
}
