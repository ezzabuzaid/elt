import type { Claim, PipelineClock } from '@eltjs/elt';

import { SqlServerDerivedStatus } from './sql-server-derived-status.ts';
import {
  type SqlServerDestination,
  connectDestination,
} from './sql-server-destination.ts';
import { warehouse } from './sql-server-warehouse.ts';

// Records in derived_status of the database of into that the pipeline skipped a
// dataset for the failure of the dataset by, as DerivedDataset.skip asks. It
// changes no relation of the dataset. dataset is the view of the dataset in
// marts, such as marts.lengths.
export async function recordSkipped(
  into: SqlServerDestination,
  {
    dataset,
    kind,
    by,
    claim,
    clock,
  }: {
    readonly dataset: string;
    readonly kind: 'view' | 'computed';
    readonly by: string;
    readonly claim: Claim;
    readonly clock: PipelineClock;
  },
): Promise<void> {
  await using dataSource = connectDestination(into);
  await warehouse.check(dataSource);
  await new SqlServerDerivedStatus(
    dataSource,
    dataset,
    kind,
    clock,
    claim,
  ).skipped(by);
}
