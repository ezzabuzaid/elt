import type { PostgresSession } from '@zukhruf/schema-drift/postgres';
import type postgres from 'postgres';

import { fixedText } from './postgres-session.ts';

// The session port of @zukhruf/schema-drift and @zukhruf/checkpoint, which
// have one shape, over postgres.js, for a host: it applies the warehouse
// declaration with it, grants its readers, and opens a checkpoint store of
// its own; the checkpoints of PostgresDestination between runs use it too. A
// query runs on sql, and a transaction runs the work in
// sql.begin, with a session of its connection. postgres.js rethrows at the
// end of sql.begin the error of each query of the transaction, a caught one
// too (uncaught in scope of postgres/src/index.js 4.2.0), which the session
// contract allows: a work never goes on after a failed query, and apply asks
// the catalog whether its ledger exists (@zukhruf/schema-drift 0.8.324,
// #7010). It moved here at the third place, from apps/proactive (#6429,
// docs/copied-checkpoint-adapters.md).
export function postgresSession(sql: postgres.Sql): PostgresSession {
  return {
    query: (text, parameters, options) =>
      queried(sql, text, parameters, options?.signal),
    transaction: async (work) => {
      await sql.begin(async (transaction) => {
        const inner: PostgresSession = {
          query: (text, parameters, options) =>
            queried(transaction, text, parameters, options?.signal),
          transaction: (nested) => nested(inner),
        };
        await work(inner);
      });
    },
  };
}

// The session of the checkpoint store and the warehouse declaration on one
// connection of postgres.js, sql of max: 1. transaction runs the work's
// transaction on that connection with BEGIN and COMMIT, as a load commits,
// so the work inside it, a stage's merge among it, runs on the same
// connection, which holds the load's TEMP stages.
export function checkpointSession(
  sql: postgres.Sql,
  transaction: (work: () => Promise<void>) => Promise<void>,
): PostgresSession {
  const inner: PostgresSession = {
    query: (text, parameters, options) =>
      queried(sql, text, parameters, options?.signal),
    transaction: (nested) => nested(inner),
  };
  return {
    query: inner.query,
    transaction: (work) => transaction(() => work(inner)),
  };
}

// The checkpoint store and the declaration send each of their texts again
// and again on a session, as the fence and the position of each commit, so
// each is prepared and waits for its Describe only at its first run.
async function queried(
  sql: postgres.Sql | postgres.TransactionSql,
  text: string,
  parameters: readonly unknown[],
  signal: AbortSignal | undefined,
): Promise<readonly Record<string, unknown>[]> {
  return await sql
    .unsafe(text, parameters.map(parameter), fixedText)
    .signal(signal);
}

// The checkpoint store sends text, numbers, bigints, booleans, null, bytes
// (the SHA-256 that keys each row, a bytea) and arrays of text, numbers or
// bytes, which its ANY and unnest cast; the declaration sends text and
// numbers. postgres.js leaves the type of each parameter to the server and
// writes the value for the type the server asks for.
function parameter(value: unknown): postgres.ParameterOrJSON<never> {
  if (Array.isArray(value)) {
    const items: (string | number | Uint8Array)[] = [];
    for (const item of value)
      if (
        typeof item === 'string' ||
        typeof item === 'number' ||
        item instanceof Uint8Array
      )
        items.push(item);
      else throw new TypeError(`A session was sent an array of ${typeof item}`);
    return items;
  }
  if (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'number' ||
    typeof value === 'bigint' ||
    typeof value === 'boolean' ||
    value instanceof Uint8Array
  )
    return value;
  throw new TypeError(`A session was sent a ${typeof value} parameter`);
}
