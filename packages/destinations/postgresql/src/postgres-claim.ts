import type { Claim } from '@eltjs/elt';

import { literal } from './identifier.ts';
import { inWarehouse } from './postgres-schemas.ts';
import type { Queries } from './postgres-session.ts';

// One row for each derived dataset of the database: what it was made from, which
// readDerivedStatus gives.
export const derivedLineage = inWarehouse('derived_lineage');

// The rows that decide claim, which no other run can claim until the
// transaction ends. A claim updates its rows in the same order, so the two never
// wait for each other in a circle.
const deciding = (claim: Claim) =>
  `SELECT dataset, definition FROM ${derivedLineage} WHERE dataset = ANY (ARRAY[${claim.datasets.map(literal).join(', ')}]::text[]) ORDER BY dataset FOR SHARE`;

// The deciding rows that each claim accepted last, as a JSON object. insertHeld
// compares them with the rows of now, so an old entry costs a statement, and
// never lets a write through.
const accepted = new WeakMap<Claim, string>();

// As holdClaim, where run sends a statement in the transaction.
export async function holdClaimBy(
  run: (
    text: string,
  ) => PromiseLike<readonly { readonly [column: string]: unknown }[]>,
  claim: Claim,
): Promise<void> {
  const definitions = new Map(
    (await run(deciding(claim))).map(({ dataset, definition }) => [
      String(dataset),
      typeof definition === 'string' ? definition : null,
    ]),
  );
  claim.check(definitions);
  accepted.set(claim, JSON.stringify(Object.fromEntries(definitions)));
}

// Refuses the write that claim is for once another definition took the dataset,
// or one below it: Claim.check on the rows that the database has now. Call it
// first in the transaction: one that already has a lock that a refresh of the
// dataset takes could wait here for a claim, which waits for a write that waits
// for that lock.
export async function holdClaim(sql: Queries, claim: Claim): Promise<void> {
  await holdClaimBy((text) => sql.unsafe(text), claim);
}

// Runs insert with the check of claim in it, as one statement in a transaction
// of its own, since a check before it would cost each refresh a round trip.
// insert writes one row where the condition that it gets is true: the deciding
// rows are the ones that claim accepted last. Others ask claim again.
export async function insertHeld(
  sql: Queries,
  claim: Claim,
  insert: (condition: string) => string,
  parameters: (string | number | null)[],
): Promise<void> {
  for (;;) {
    const definitions = accepted.get(claim);
    if (definitions !== undefined) {
      const written = await sql.unsafe(
        `${insert(`(SELECT coalesce(jsonb_object_agg(dataset, definition), '{}') FROM (${deciding(claim)}) AS held) = ${literal(definitions)}::jsonb`)} RETURNING 1`,
        parameters,
      );
      if (written.length > 0) return;
    }
    await holdClaim(sql, claim);
  }
}
