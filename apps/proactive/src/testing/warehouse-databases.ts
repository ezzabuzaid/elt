import type { Postgres, PostgresTemplate } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import { postgresSession, warehouse } from '@eltjs/elt-postgresql';

import { cursors } from '../engine/automations.ts';

// A copy of packages/destinations/postgresql/src/testing/warehouse-databases.ts
// (docs/copied-test-helpers.md): the databases of a test server, each a clone
// of a template where the warehouse declaration of elt-postgresql and the
// cursors of the automations are applied, as main.ts applies them.
export function warehouseDatabases(server: Postgres): PostgresTemplate {
  return server.template({
    key: [...warehouse.statements, ...cursors.statements].join(';\n'),
    build: async ({ connectionString }) => {
      const sql = postgres(connectionString, { max: 1, onnotice: () => {} });
      try {
        await warehouse.apply(postgresSession(sql), { rows: 'replace' });
        await cursors.apply(postgresSession(sql), { rows: 'keep' });
      } finally {
        await sql.end();
      }
    },
  });
}
