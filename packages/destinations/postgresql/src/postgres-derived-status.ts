import type postgres from 'postgres';

import { DerivedStatus, type PipelineClock } from '@eltjs/elt';

import { warehouse } from './postgres-schemas.ts';
import type { Queries } from './postgres-session.ts';

// One row for each derived dataset of the database: what its refreshes left,
// which readers see through marts.derived_status. Its statement is in the
// warehouse declaration (postgres-warehouse.ts).
export const derivedStatus = `${warehouse}.derived_status`;

// The derived_status of the database, where dataset is the view of the
// dataset in marts, such as marts.lengths.
export class PostgresDerivedStatus extends DerivedStatus {
  readonly #sql: postgres.Sql;
  readonly #dataset: string;
  readonly #kind: 'view' | 'computed';

  // sql is a session outside any transaction, between the dataset's own.
  constructor(
    sql: postgres.Sql,
    dataset: string,
    kind: 'view' | 'computed',
    clock: PipelineClock,
  ) {
    super(clock);
    this.#sql = sql;
    this.#dataset = dataset;
    this.#kind = kind;
  }

  // Inside the transaction of a commit that settled count inputs.
  async settled(sql: Queries, count: number): Promise<void> {
    await sql.unsafe(
      `UPDATE ${derivedStatus} SET pending = GREATEST(pending - $1, 0) WHERE dataset = $2`,
      [count, this.#dataset],
    );
  }

  // In a statement of its own, which takes no commit number: the status is
  // no data of a position. The dataset checked the warehouse when its refresh
  // began.
  protected override async write(
    values: Readonly<Record<string, string | number | null>>,
  ): Promise<void> {
    const columns = ['dataset', 'kind', ...Object.keys(values)];
    const placeholders = columns.map((_, index) => `$${index + 1}`);
    const assignments = columns
      .slice(1)
      .map((column) => `${column} = excluded.${column}`);
    await this.#sql.unsafe(
      `INSERT INTO ${derivedStatus} (${columns.join(', ')}) VALUES (${placeholders.join(', ')}) ON CONFLICT (dataset) DO UPDATE SET ${assignments.join(', ')}`,
      [this.#dataset, this.#kind, ...Object.values(values)],
    );
  }
}
