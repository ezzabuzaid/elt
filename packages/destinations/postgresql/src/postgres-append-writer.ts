import { inWarehouse } from './postgres-schemas.ts';
import { PostgresWriter } from './postgres-writer.ts';

export class PostgresAppendWriter extends PostgresWriter {
  // A mode change releases the deduplication index. Dropping only one that
  // exists avoids an exclusive lock that would block readers every run.
  protected override initialize(
    _replacing: boolean,
    indexes: readonly string[],
  ): readonly string[] {
    return indexes.map((index) => `DROP INDEX ${inWarehouse(index)}`);
  }
}
