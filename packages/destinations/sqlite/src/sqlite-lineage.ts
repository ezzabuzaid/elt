import { type BigIntStats, statSync } from 'node:fs';
import type { DatabaseSync } from 'node:sqlite';

import { UnavailableError, open } from '@zukhruf/sqlite-open';
import { transaction } from '@zukhruf/sqlite-transaction';

import {
  type Claim,
  type LineageRow,
  LineageStore,
  type OpenLineage,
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
      `SELECT coalesce(l."dataset", s."dataset") AS "dataset", s."kind", l."relations", l."reads", l."fingerprint", l."definition", l."claim"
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

// Refuses the write that claim is for once another definition took the dataset,
// or one below it: Claim.check on the rows that the file has now. Call it first
// in an immediate transaction, since no other run can claim until that ends.
export function holdClaim(database: DatabaseSync, claim: Claim): void {
  const taken = database.prepare(
    `SELECT "definition" FROM ${derivedLineage} WHERE "dataset" = ?`,
  );
  claim.check(
    new Map(
      claim.datasets.map((dataset) => {
        const definition = taken.get(dataset)?.definition;
        return [dataset, typeof definition === 'string' ? definition : null];
      }),
    ),
  );
}

// The derived_lineage of a file.
export class SQLiteLineage extends LineageStore {
  readonly #path: string;

  constructor(path: string) {
    super();
    this.#path = path;
    Object.freeze(this);
  }

  override async open(): Promise<OpenLineage> {
    return new OpenSQLiteLineage(this.#path);
  }

  override key(name: string): string {
    return identifiers.key(name);
  }
}

interface OpenFile {
  readonly database: DatabaseSync;
  readonly file: BigIntStats | undefined;
}

// As bigint, since an inode can be more than a number holds exactly.
function fileAt(path: string): BigIntStats | undefined {
  try {
    return statSync(path, { bigint: true, throwIfNoEntry: false });
  } catch (error) {
    throw UnavailableError.from(path, error) ?? error;
  }
}

function openChecked(path: string): OpenFile {
  // Before the open, so a file that comes to the path between the two is
  // opened again, and never taken for the one that is open.
  const file = fileAt(path);
  using opening = new DisposableStack();
  const database = opening.use(open(path, { timeout: busyTimeout }));
  warehouse.check(database);
  opening.move();
  return { database, file };
}

// On one connection, which holds no lock between two calls.
class OpenSQLiteLineage implements OpenLineage {
  readonly #path: string;
  #open: OpenFile;

  constructor(path: string) {
    this.#path = path;
    this.#open = openChecked(path);
  }

  // The connection to the file that is at the path now. SQLite goes on with a
  // file that another process deleted, and its own test for that
  // (SQLITE_FCNTL_HAS_MOVED) is not in node:sqlite.
  #current(): DatabaseSync {
    const { database, file } = this.#open;
    const now = fileAt(this.#path);
    if (now !== undefined && now.dev === file?.dev && now.ino === file.ino)
      return database;
    this.#open = openChecked(this.#path);
    database.close();
    return this.#open.database;
  }

  async read(): Promise<LineageRow[]> {
    return lineageRows(this.#current());
  }

  async change(
    next: (rows: readonly LineageRow[]) => readonly RecordedLineage[],
  ): Promise<void> {
    const database = this.#current();
    transaction(
      database,
      () => {
        const write = database.prepare(
          `INSERT OR REPLACE INTO ${derivedLineage} ("dataset", "relations", "reads", "fingerprint", "definition", "claim") VALUES (?, ?, ?, ?, ?, ?)`,
        );
        for (const { dataset, relations, reads, fingerprint, taken } of next(
          lineageRows(database),
        ))
          write.run(
            dataset,
            JSON.stringify(relations),
            reads === null ? null : JSON.stringify(reads),
            fingerprint,
            taken === null ? null : taken.definition,
            taken === null ? null : taken.claim,
          );
      },
      { mode: 'immediate' },
    );
  }

  async [Symbol.asyncDispose](): Promise<void> {
    this.#open.database.close();
  }
}
