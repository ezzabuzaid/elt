import { hash } from 'node:crypto';

// What a derived dataset was made from when its last refresh ended: the names
// of the relations that it reads itself, and one fingerprint of its own
// definition and of all that it reads, at any depth. Both are null while that
// is not known, which is not the same as reads: [], a dataset that reads
// nothing. fingerprint alone is null while a dataset below it is not known, and
// while the dataset keeps a row that another definition may have made.
export type DerivedLineage =
  | { readonly reads: readonly string[]; readonly fingerprint: string | null }
  | { readonly reads: null; readonly fingerprint: null };

export const notKnown = { reads: null, fingerprint: null } as const;

// Which definition last took a dataset to make it, and the id of that claim.
// definition is a SHA-256, null when the dataset could not tell it. claim is a
// random UUID and no count, so a file that takes the place of another one never
// has the claim of a run by chance.
export type Taken = {
  readonly definition: string | null;
  readonly claim: string;
};

// The lineage of a dataset as the pipeline recorded it, with every relation that
// the dataset makes, so a pipeline that does not declare the dataset finds it by
// each of them. taken is null while no refresh took the dataset since the store
// has the columns of it.
export type RecordedLineage = DerivedLineage & {
  readonly dataset: string;
  readonly relations: readonly string[];
  readonly taken: Taken | null;
};

// A dataset that only derived_status knows, such as one that an older elt
// refreshed. relations is null while the store cannot tell what it makes.
type FormerDataset = typeof notKnown & {
  readonly dataset: string;
  readonly relations: readonly string[] | null;
  readonly taken: null;
};

export type LineageRow = RecordedLineage | FormerDataset;

// The derived_lineage of one store, which the pipeline writes and no kind of
// dataset does.
export abstract class LineageStore {
  // Rejects with SchemaDriftError while the store does not hold the warehouse
  // declaration. A read does not check it again (ADR 0065).
  abstract open(signal: AbortSignal | undefined): Promise<OpenLineage>;

  // The form that two names share when the store takes them for one, as
  // Identifiers.key gives it.
  abstract key(name: string): string;
}

// The derived_lineage of a store that is open for the refreshes that follow each
// other.
export interface OpenLineage extends AsyncDisposable {
  // One row for each dataset that derived_lineage or derived_status knows, as
  // the store has them now.
  read(signal: AbortSignal | undefined): Promise<LineageRow[]>;

  // Replaces the rows that next gives of the rows that the store has now, in one
  // transaction that no other change of them can enter.
  change(
    next: (rows: readonly LineageRow[]) => readonly RecordedLineage[],
    signal: AbortSignal | undefined,
  ): Promise<void>;
}

// The row of a dataset that a store read from derived_lineage, joined with the
// kind that derived_status has of it. raw gives the table that keeps the rows of
// a relation, and stored has the key of each relation of the store. A computed
// dataset of an older elt has the relations of its name. Another kind that says
// computed, such as a keyword index, has no raw table, and can have others.
export function lineageRow(
  row: Readonly<Record<string, unknown>>,
  {
    raw,
    key,
    stored,
  }: {
    readonly raw: (relation: string) => string;
    readonly key: (name: string) => string;
    readonly stored: ReadonlySet<string>;
  },
): LineageRow {
  const dataset = String(row.dataset);
  if (row.relations !== null) {
    const claim = storedText('claim', row.claim);
    return {
      dataset,
      relations: storedNames(row.relations),
      ...storedLineage(row.reads, row.fingerprint),
      taken:
        claim === null
          ? null
          : { definition: storedText('definition', row.definition), claim },
    };
  }
  if (row.kind === 'view')
    return { dataset, relations: [dataset], ...notKnown, taken: null };
  const told = stored.has(key(raw(dataset))) || !stored.has(key(dataset));
  const parts = `${dataset}_parts`;
  return {
    dataset,
    relations: told ? [dataset, raw(dataset), parts, raw(parts)] : null,
    ...notKnown,
    taken: null,
  };
}

// The lineage that the columns reads, a list of names or its JSON text, and
// fingerprint hold.
export function storedLineage(
  reads: unknown,
  fingerprint: unknown,
): DerivedLineage {
  if (reads === null) return notKnown;
  return {
    reads: storedNames(reads),
    fingerprint: storedText('fingerprint', fingerprint),
  };
}

function storedText(column: string, value: unknown): string | null {
  if (value === null || typeof value === 'string') return value;
  throw new TypeError(`derived_lineage gave a ${column} that is not text`);
}

function storedNames(value: unknown): readonly string[] {
  const names: unknown = typeof value === 'string' ? JSON.parse(value) : value;
  if (
    !Array.isArray(names) ||
    !names.every((name): name is string => typeof name === 'string')
  )
    throw new TypeError('derived_lineage gave names that are not a list');
  return names;
}

// The key of each dataset of names and of all that they read, at any depth. rows
// has each dataset by its key. A name with no row is a table that a copy or the
// host makes, so nothing is below it.
export function withAllBelow(
  rows: ReadonlyMap<string, DerivedLineage>,
  names: Iterable<string>,
  key: (name: string) => string,
): ReadonlySet<string> {
  const found = new Set<string>();
  const left = [...names];
  for (let name = left.pop(); name !== undefined; name = left.pop()) {
    const at = key(name);
    const row = rows.get(at);
    if (row === undefined || found.has(at)) continue;
    found.add(at);
    left.push(...(row.reads ?? []));
  }
  return found;
}

// The Merkle form of SQLMesh and Dagster: the hash of a dataset holds the hash
// of each dataset that it reads, so it moves with every change below it. Null
// while the fingerprint of one of them is.
export function lineageFingerprint(
  definition: string,
  reads: readonly {
    readonly name: string;
    readonly fingerprint?: string | null;
  }[],
): string | null {
  if (reads.some(({ fingerprint }) => fingerprint === null)) return null;
  return hash(
    'sha256',
    JSON.stringify([
      definition,
      reads.map(({ name, fingerprint }) =>
        fingerprint === undefined ? [name] : [name, fingerprint],
      ),
    ]),
  );
}
