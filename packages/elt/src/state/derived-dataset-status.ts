import { type DerivedLineage, withAllBelow } from '../core/derived-lineage.ts';
import type { DerivedCounts } from '../core/derived-status.ts';

// Only a refresh that failed has an error.
type Unfinished<State extends 'waiting' | 'refreshing'> = {
  readonly state: State;
  readonly complete: false;
  readonly error: null;
};
type Failed = {
  readonly state: 'failed';
  readonly complete: false;
  readonly error: string;
};
// The pipeline did not refresh it, since it reads the dataset skippedBy, which
// failed, also through others. Its data stays.
type Skipped = {
  readonly state: 'skipped';
  readonly complete: false;
  readonly error: null;
  readonly skippedBy: string;
};
type Current<Complete extends boolean> = {
  readonly state: 'current';
  readonly complete: Complete;
  readonly error: null;
};

// What the refreshes of one derived dataset left, as its row of
// derived_status records it. complete: it is current, and no input of a
// computed dataset failed or is still to compute. asOf: when the last refresh
// that ended current began to read. rule: the fingerprint of the rule in the
// last refresh that ended current and compared the rows; null before one, and
// for a dataset that no Rule makes. A computed dataset has no counts until a
// refresh counted its inputs, so it then waits, failed or was skipped.
export type DerivedDatasetStatus = {
  readonly dataset: string;
  readonly asOf: string | null;
} & (
  | ({ readonly kind: 'view' } & (
      Unfinished<'waiting' | 'refreshing'> | Failed | Skipped | Current<true>
    ))
  | ({ readonly kind: 'computed'; readonly rule: null } & (
      Unfinished<'waiting'> | Failed | Skipped
    ))
  | ({
      readonly kind: 'computed';
      readonly rule: string | null;
    } & DerivedCounts &
      (
        | Unfinished<'waiting' | 'refreshing'>
        | Failed
        | Skipped
        | Current<boolean>
      ))
);

// A row of the derived_status view of a destination, with as_of as ISO text,
// and whether the database has the relation that the dataset is named after.
export type DerivedStatusRow = {
  readonly dataset: unknown;
  readonly kind: unknown;
  readonly state: unknown;
  readonly asOf: string | null;
  readonly error: unknown;
  readonly skippedBy: unknown;
  readonly inputs: unknown;
  readonly computed: unknown;
  readonly empty: unknown;
  readonly failed: unknown;
  readonly pending: unknown;
  readonly rule: unknown;
  readonly relationExists: boolean;
};

// What the refreshes of the derived datasets of one store left. complete: there
// is a dataset, and each one is complete, so a store with nothing built is not
// complete.
export type DerivedStatuses = {
  readonly complete: boolean;
  readonly datasets: readonly DerivedDatasetStatus[];
};

// The statuses that the rows of derived_status record, in the order of the
// rows. A store that has no history to read gives no rows.
export function recordedDerivedStatuses(
  rows: readonly DerivedStatusRow[],
): DerivedStatuses {
  const datasets = rows
    .map(recordedDerivedStatus)
    .filter((status) => status !== null);
  return {
    complete: datasets.length > 0 && datasets.every(({ complete }) => complete),
    datasets,
  };
}

// What the refreshes of some datasets left, and of all that they read, at any
// depth. missing: each name asked for, and each dataset below one, of which the
// store has no status or no relation. complete: nothing is missing, and each
// dataset is complete and has a fingerprint.
export type TracedDerivedStatuses = {
  readonly complete: boolean;
  readonly datasets: readonly (DerivedDatasetStatus & DerivedLineage)[];
  readonly missing: readonly string[];
};

// The statuses of the datasets of names and of all that they read, in the order
// of the rows. rows holds each dataset that derived_status or derived_lineage
// knows; status is null when derived_status does not. key is that of the
// LineageStore.
export function tracedDerivedStatuses(
  rows: readonly {
    readonly dataset: string;
    readonly status: DerivedStatusRow | null;
    readonly lineage: DerivedLineage;
  }[],
  names: readonly string[],
  key: (name: string) => string,
): TracedDerivedStatuses {
  const lineages = new Map(
    rows.map(({ dataset, lineage }) => [key(dataset), lineage]),
  );
  const traced = withAllBelow(lineages, names, key);
  const missing = new Set(names.filter((name) => !traced.has(key(name))));
  const datasets: (DerivedDatasetStatus & DerivedLineage)[] = [];
  for (const { dataset, status, lineage } of rows) {
    if (!traced.has(key(dataset))) continue;
    const recorded = status === null ? null : recordedDerivedStatus(status);
    if (recorded === null) missing.add(dataset);
    else datasets.push({ ...recorded, ...lineage });
  }
  return {
    complete:
      datasets.length > 0 &&
      missing.size === 0 &&
      datasets.every(
        ({ complete, fingerprint }) => complete && fingerprint !== null,
      ),
    datasets,
    missing: [...missing],
  };
}

// The rule of a derived_status row, a nullable text column.
function ruleFingerprint(rule: unknown): string | null {
  if (rule === null || typeof rule === 'string') return rule;
  throw new TypeError('derived_status gave a rule that is not text');
}

// A derived_status row as the status that it records; null for a row whose
// relation is gone, such as one of a dataset that the pipeline no longer
// declares. A dataset that waits, failed or was skipped can have no relation
// yet, so its row always counts.
function recordedDerivedStatus(
  row: DerivedStatusRow,
): DerivedDatasetStatus | null {
  const state = derivedState(row.state);
  if (!row.relationExists && (state === 'refreshing' || state === 'current'))
    return null;
  const dataset = { dataset: String(row.dataset), asOf: row.asOf };
  const failure = { complete: false, error: String(row.error) } as const;
  const skipped = {
    complete: false,
    error: null,
    skippedBy: String(row.skippedBy),
  } as const;
  const unfinished = { complete: false, error: null } as const;
  if (row.kind === 'view') {
    const view = { ...dataset, kind: 'view' } as const;
    switch (state) {
      case 'failed':
        return { ...view, state, ...failure };
      case 'skipped':
        return { ...view, state, ...skipped };
      case 'current':
        return { ...view, state, complete: true, error: null };
      default:
        return { ...view, state, ...unfinished };
    }
  }
  if (row.kind !== 'computed')
    throw new TypeError(`Unknown kind of derived dataset ${String(row.kind)}`);
  if (row.inputs === null) {
    const uncounted = { ...dataset, kind: 'computed', rule: null } as const;
    switch (state) {
      case 'failed':
        return { ...uncounted, state, ...failure };
      case 'skipped':
        return { ...uncounted, state, ...skipped };
      case 'waiting':
        return { ...uncounted, state, ...unfinished };
      default:
        throw new TypeError(
          `derived_status gave the ${state} dataset ${dataset.dataset} no counts`,
        );
    }
  }
  const counted = {
    ...dataset,
    kind: 'computed' as const,
    inputs: Number(row.inputs),
    computed: Number(row.computed),
    empty: Number(row.empty),
    failed: Number(row.failed),
    pending: Number(row.pending),
    rule: ruleFingerprint(row.rule),
  };
  switch (state) {
    case 'failed':
      return { ...counted, state, ...failure };
    case 'skipped':
      return { ...counted, state, ...skipped };
    case 'current':
      return {
        ...counted,
        state,
        complete: counted.failed === 0 && counted.pending === 0,
        error: null,
      };
    default:
      return { ...counted, state, ...unfinished };
  }
}

function derivedState(value: unknown): DerivedDatasetStatus['state'] {
  switch (value) {
    case 'waiting':
    case 'refreshing':
    case 'current':
    case 'failed':
    case 'skipped':
      return value;
    default:
      throw new TypeError(
        `Unknown state of a derived dataset ${String(value)}`,
      );
  }
}
