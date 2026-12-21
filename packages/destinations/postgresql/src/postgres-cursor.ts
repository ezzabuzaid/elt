import type { Clock } from '@zukhruf/async';
import type postgres from 'postgres';

import { statementLimit } from './postgres-session.ts';

// The rows that one fetch of a cursor takes.
const fetched = 1000;

// The rows of query in batches, as postgres.js's cursor fetches them, each
// fetch canceled once it takes longer than the statement limit of url, which
// postgres.js does not count for a cursor (ADR 0019). The time the caller
// takes a batch, between fetches, does not count. .signal() replaces the
// query's own signal, so the cursor joins the signal of its owner too (elt
// ADR 0050).
export async function* boundedCursor<Row extends postgres.MaybeRow>(
  query: postgres.PendingQuery<Row[]>,
  {
    url,
    clock,
    signal,
  }: {
    readonly url: string;
    readonly clock: Clock;
    readonly signal: AbortSignal | undefined;
  },
): AsyncGenerator<NonNullable<Row>[]> {
  const limit = statementLimit(url) * 1000;
  const timedOut = new AbortController();
  const batches = query
    .signal(
      signal === undefined
        ? timedOut.signal
        : AbortSignal.any([timedOut.signal, signal]),
    )
    .cursor(fetched);
  let fetching = clock.setTimeout(() => timedOut.abort(), limit);
  try {
    for await (const rows of batches) {
      clock.clearTimeout(fetching);
      yield rows;
      fetching = clock.setTimeout(() => timedOut.abort(), limit);
    }
  } finally {
    clock.clearTimeout(fetching);
  }
}
