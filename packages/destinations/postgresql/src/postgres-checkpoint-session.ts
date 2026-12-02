import type { PostgresSession } from '@zukhruf/schema-drift/postgres';
import type postgres from 'postgres';

// The session port of @zukhruf/schema-drift and @zukhruf/checkpoint, which
// have one shape, over postgres.js, for a host: it applies the warehouse
// declaration with it, grants its readers, and opens a checkpoint store of
// its own. A query runs on sql, and a transaction runs the work with BEGIN
// and COMMIT on a connection that it reserves of sql, with a session of that
// connection. Not sql.begin: postgres.js rethrows at its end the error of
// each query of its transaction, a caught one too (uncaughtError of
// postgres/src/index.js 3.4.9), so a work that catches a failed query and
// rolls back to a savepoint, as apply of schema-drift does when no ledger
// is there, would fail. It moved here at the third place, from apps/proactive
// (#6429, docs/copied-checkpoint-adapters.md).
export function postgresSession(sql: postgres.Sql): PostgresSession {
  return {
    query: (text, parameters, options) =>
      queried(sql, text, parameters, options?.signal),
    transaction: async (work) => {
      const reserved = await sql.reserve();
      try {
        const inner: PostgresSession = {
          query: (text, parameters, options) =>
            queried(reserved, text, parameters, options?.signal),
          transaction: (nested) => nested(inner),
        };
        await inTransaction(reserved, () => work(inner));
      } finally {
        reserved.release();
      }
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

// A transaction of a connection that no load numbers, such as the one of a
// reset between runs.
export async function inTransaction(
  sql: postgres.Sql,
  work: () => Promise<void>,
): Promise<void> {
  await sql.unsafe('BEGIN');
  try {
    await work();
    await sql.unsafe('COMMIT');
  } catch (error) {
    await sql.unsafe('ROLLBACK');
    throw error;
  }
}

async function queried(
  sql: postgres.Sql | postgres.TransactionSql,
  text: string,
  parameters: readonly unknown[],
  signal: AbortSignal | undefined,
): Promise<readonly Record<string, unknown>[]> {
  const pending = sql.unsafe(
    text,
    parameters.map((value) => parameter(sql, value)),
  );
  const cancel = () => pending.cancel();
  signal?.addEventListener('abort', cancel, { once: true });
  try {
    return await pending;
  } finally {
    signal?.removeEventListener('abort', cancel);
  }
}

// The checkpoint store sends text, numbers, bigints, booleans, null, bytes
// (the SHA-256 that keys each row, a bytea) and arrays of text, numbers or
// bytes, for its ANY and unnest; the declaration sends text and numbers. The
// types of postgres.js leave bigint out, so a bigint goes as a typed int8
// (oid 20), the type postgres.js gives one at run time.
function parameter(
  sql: postgres.Sql | postgres.TransactionSql,
  value: unknown,
): postgres.ParameterOrJSON<never> {
  if (typeof value === 'bigint') return sql.typed(value, 20);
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
    return sql.array(items);
  }
  if (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'number' ||
    typeof value === 'boolean' ||
    value instanceof Uint8Array
  )
    return value;
  throw new TypeError(`A session was sent a ${typeof value} parameter`);
}
