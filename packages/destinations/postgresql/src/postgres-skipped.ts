import type { Claim, PipelineClock } from '@eltjs/elt';

import { postgresSession } from './postgres-checkpoint-session.ts';
import { PostgresDerivedStatus } from './postgres-derived-status.ts';
import type { PostgresDestination } from './postgres-destination.ts';
import { PostgresSession, Stopping } from './postgres-session.ts';
import { warehouse } from './postgres-warehouse.ts';

// Records in derived_status of the database of into that the pipeline skipped a
// dataset for the failure of the dataset by, as DerivedDataset.skip asks. It
// changes no relation of the dataset. dataset is the view of the dataset in
// marts, such as marts.lengths.
export async function recordSkipped(
  into: PostgresDestination,
  {
    dataset,
    kind,
    by,
    claim,
    clock,
    signal,
  }: {
    readonly dataset: string;
    readonly kind: 'view' | 'computed';
    readonly by: string;
    readonly claim: Claim;
    readonly clock: PipelineClock;
    readonly signal: AbortSignal | undefined;
  },
): Promise<void> {
  await using session = new PostgresSession(into.url, 'elt-derived');
  await warehouse.check(postgresSession(session.sql), { signal });
  await new PostgresDerivedStatus(
    new Stopping(session.sql, signal),
    dataset,
    kind,
    clock,
    claim,
  ).skipped(by);
}
