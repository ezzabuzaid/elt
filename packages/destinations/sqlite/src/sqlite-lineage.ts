import type { DatabaseSync } from 'node:sqlite';

import { open } from '@zukhruf/sqlite-open';
import { transaction } from '@zukhruf/sqlite-transaction';

import {
  type LineageRow,
  LineageStore,
  type RecordedLineage,
  lineageRow,
} from '@eltjs/elt';

import { busyTimeout } from './busy-timeout.ts';
import { identifiers, rawTable } from './sqlite-identifiers.ts';
import {
  derivedLineage,
  derivedStatus,
  syncHistory,
  warehouse,
} from './sqlite-warehouse.ts';

// One row for each dataset that the lineage or derived_status of the file knows.
function lineageRows(database: DatabaseSync): LineageRow[] {
  const key = (name: string) => identifiers.key(name);
  const stored = new Set(
    database
      .prepare('SELECT "name" FROM main.sqlite_schema')
      .all()
      .map(({ name }) => key(String(name))),
  );
  return database
    .prepare(
      `SELECT coalesce(l."dataset", s."dataset") AS "dataset", s."kind", l."relations", l."reads", l."fingerprint"
      FROM ${derivedLineage} l FULL JOIN ${derivedStatus} s ON l."dataset" = s."dataset"`,
    )
    .all()
    .map((row) => lineageRow(row, { raw: rawTable, key, stored }));
}

// Each relation that a dataset which the file knows makes; none before the host
// applied the warehouse, or while it has the one of an older elt, which a refresh
// refuses.
export function recordedRelations(database: DatabaseSync): string[] {
  if (syncHistory.drift(database).drift !== 'fits') return [];
  return lineageRows(database).flatMap(
    ({ dataset, relations }) => relations ?? [dataset],
  );
}

// The derived_lineage of a file, on a connection of its own for each call.
export class SQLiteLineage extends LineageStore {
  readonly #path: string;

  constructor(path: string) {
    super();
    this.#path = path;
    Object.freeze(this);
  }

  override async read(): Promise<LineageRow[]> {
    using database = open(this.#path, { timeout: busyTimeout });
    warehouse.check(database);
    return lineageRows(database);
  }

  override async change(
    next: (rows: readonly LineageRow[]) => readonly RecordedLineage[],
  ): Promise<void> {
    using database = open(this.#path, { timeout: busyTimeout });
    transaction(
      database,
      () => {
        const write = database.prepare(
          `INSERT OR REPLACE INTO ${derivedLineage} ("dataset", "relations", "reads", "fingerprint") VALUES (?, ?, ?, ?)`,
        );
        for (const { dataset, relations, reads, fingerprint } of next(
          lineageRows(database),
        ))
          write.run(
            dataset,
            JSON.stringify(relations),
            reads === null ? null : JSON.stringify(reads),
            fingerprint,
          );
      },
      { mode: 'immediate' },
    );
  }

  override key(name: string): string {
    return identifiers.key(name);
  }
}
