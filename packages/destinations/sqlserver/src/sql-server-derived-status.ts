import type { SqlServerQueryable } from '@zukhruf/sql/sqlserver';

import { type Claim, DerivedStatus, type PipelineClock } from '@eltjs/elt';

import { holdClaimAndLock } from './sql-server-lineage.ts';
import { derivedStatus as table } from './sql-server-warehouse.ts';

// The derived_status of the database, where dataset is the view of the
// dataset in marts, such as marts.lengths.
export class SqlServerDerivedStatus extends DerivedStatus {
  readonly #queryable: SqlServerQueryable;
  readonly #dataset: string;
  readonly #kind: 'view' | 'computed';
  readonly #claim: Claim;

  // queryable is outside any transaction, between the dataset's own.
  constructor(
    queryable: SqlServerQueryable,
    dataset: string,
    kind: 'view' | 'computed',
    clock: PipelineClock,
    claim: Claim,
  ) {
    super(clock);
    this.#queryable = queryable;
    this.#dataset = dataset;
    this.#kind = kind;
    this.#claim = claim;
  }

  // Inside the transaction of a commit that settled count inputs.
  async settled(transaction: SqlServerQueryable, count: number): Promise<void> {
    await transaction.query(
      `UPDATE ${table} SET [pending] = GREATEST([pending] - CAST(@count AS bigint), 0) WHERE [dataset] = @dataset`,
      { count: String(count), dataset: this.#dataset },
    );
  }

  // In a transaction of its own, which checks claim and takes no commit number:
  // the status is no data of a position. The lock of the table serializes the
  // update and the insert of one row. Each value is text, which SQL Server
  // converts to the type of its column: an ISO 8601 time to datetimeoffset, a
  // count to bigint.
  protected override async write(
    values: Readonly<Record<string, string | number | null>>,
  ): Promise<void> {
    const columns = ['kind', ...Object.keys(values)];
    await this.#queryable.transaction(async (transaction) => {
      await holdClaimAndLock(transaction, this.#claim, this.#dataset, table);
      await transaction.query(
        `UPDATE ${table} SET ${columns.map((column) => `[${column}] = @${column}`).join(', ')} WHERE [dataset] = @dataset;
         IF @@ROWCOUNT = 0
           INSERT INTO ${table} ([dataset], ${columns.map((column) => `[${column}]`).join(', ')})
           VALUES (@dataset, ${columns.map((column) => `@${column}`).join(', ')});`,
        {
          dataset: this.#dataset,
          kind: this.#kind,
          ...Object.fromEntries(
            Object.entries(values).map(([column, value]) => [
              column,
              value === null ? null : String(value),
            ]),
          ),
        },
      );
    });
  }
}
