import type { PostgresQueryable } from '@zukhruf/sql/postgres';
import { PostgresJsQueryable } from '@zukhruf/sql/postgres-js';
import type postgres from 'postgres';

// The port of @zukhruf/sql that @zukhruf/schema-drift and @zukhruf/checkpoint
// call, over a session of postgres.js, for a host: it applies the warehouse
// declaration with it, grants its readers, and opens a checkpoint store of
// its own; the checkpoints of PostgresDestination between runs use it too.
export function postgresSession(sql: postgres.Sql): PostgresQueryable {
  return new PostgresJsQueryable(sql);
}
