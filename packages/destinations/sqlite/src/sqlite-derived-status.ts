import type { DatabaseSync } from 'node:sqlite';

import { transaction } from '@zukhruf/sqlite-transaction';

import { type Claim, DerivedStatus, type PipelineClock } from '@eltjs/elt';

import { holdClaim } from './sqlite-lineage.ts';
import { derivedStatus, warehouse } from './sqlite-warehouse.ts';

// The derived_status of the file: each write is a transaction of its own, which
// checks claim.
// It opens on a file where the host applied the warehouse declaration: the
// constructor checks it, and throws SchemaDriftError when an object is
// missing or stale.
export class SQLiteDerivedStatus extends DerivedStatus {
  readonly #database: DatabaseSync;
  readonly #dataset: string;
  readonly #kind: 'view' | 'computed';
  readonly #claim: Claim;

  constructor(
    database: DatabaseSync,
    dataset: string,
    kind: 'view' | 'computed',
    clock: PipelineClock,
    claim: Claim,
  ) {
    super(clock);
    warehouse.check(database);
    this.#database = database;
    this.#dataset = dataset;
    this.#kind = kind;
    this.#claim = claim;
  }

  // Inside the transaction of a commit that settled count inputs.
  settled(count: number): void {
    this.#database
      .prepare(
        `UPDATE ${derivedStatus} SET "pending" = max("pending" - ?, 0) WHERE "dataset" = ?`,
      )
      .run(count, this.#dataset);
  }

  protected override async write(
    values: Readonly<Record<string, string | number | null>>,
  ): Promise<void> {
    transaction(
      this.#database,
      () => {
        holdClaim(this.#database, this.#claim);
        const columns = ['dataset', 'kind', ...Object.keys(values)];
        const names = columns.map((column) => `"${column}"`);
        const placeholders = columns.map(() => '?');
        const assignments = names
          .slice(1)
          .map((name) => `${name} = excluded.${name}`);
        this.#database
          .prepare(
            `INSERT INTO ${derivedStatus} (${names.join(', ')}) VALUES (${placeholders.join(', ')}) ON CONFLICT ("dataset") DO UPDATE SET ${assignments.join(', ')}`,
          )
          .run(this.#dataset, this.#kind, ...Object.values(values));
      },
      { mode: 'immediate' },
    );
  }
}
