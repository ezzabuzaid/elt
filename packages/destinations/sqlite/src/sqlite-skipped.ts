import { open } from '@zukhruf/sqlite-open';

import type { Claim, PipelineClock } from '@eltjs/elt';

import { busyTimeout } from './busy-timeout.ts';
import { SQLiteDerivedStatus } from './sqlite-derived-status.ts';
import type { SQLiteDestination } from './sqlite-destination.ts';

// Records in derived_status of the file of into that the pipeline skipped a
// dataset for the failure of the dataset by, as DerivedDataset.skip asks. It
// changes no relation of the dataset.
export async function recordSkipped(
  into: SQLiteDestination,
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
  using database = open(into.path, { timeout: busyTimeout });
  await new SQLiteDerivedStatus(database, dataset, kind, clock, claim).skipped(
    by,
  );
}
