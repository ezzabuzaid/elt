import type { Postgres, PostgresTemplate } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import { postgresSession } from '../postgres-checkpoint-session.ts';
import { warehouse } from '../postgres-warehouse.ts';

// The databases of a test server, each a clone of a template where the
// warehouse declaration is applied, as a host applies it before a pass. The
// key is the declaration's statements, so a change to them builds a new
// template.
export function warehouseDatabases(server: Postgres): PostgresTemplate {
  return server.template({
    key: warehouse.statements.join(';\n'),
    build: async ({ connectionString }) => {
      await using sql = postgres(connectionString, {
        max: 1,
        onnotice: () => {},
      });
      await warehouse.apply(postgresSession(sql), { rows: 'replace' });
    },
  });
}
