import { isDeepStrictEqual } from 'node:util';

import type { DerivedDataset, Reads } from './derived-dataset.ts';
import {
  type DerivedLineage,
  type LineageRow,
  type OpenLineage,
  type RecordedLineage,
  lineageFingerprint,
  notKnown,
  withAllBelow,
} from './derived-lineage.ts';
import type { Target as DestinationTarget } from './target.ts';

// Records what each derived dataset is made from, around its refresh (ADR
// 0065). It keeps each store open until it is disposed, and never the rows of
// one, since another pipeline can write them between two refreshes.
export class LineageRecorder<
  Target extends DestinationTarget,
> implements AsyncDisposable {
  readonly #openByTarget = new Map<
    DerivedDataset<Target>['into'],
    OpenLineage
  >();
  readonly #opened = new AsyncDisposableStack();
  readonly #datasets: readonly DerivedDataset<Target>[];
  readonly #signal: AbortSignal | undefined;

  constructor({
    datasets,
    signal,
  }: {
    datasets: readonly DerivedDataset<Target>[];
    signal: AbortSignal | undefined;
  }) {
    this.#datasets = datasets;
    this.#signal = signal;
  }

  // Runs refresh, which refreshes dataset. When dataset is made from something
  // else than its row says, the row and those of the datasets above it are not
  // known from before the refresh until each one ended, so a process that stops
  // in between leaves no row that is wrong. Each change regards the rows of its
  // own transaction, since another pipeline can write them during a round.
  // refresh calls leavesForeignRow as a RefreshTrigger says.
  async refresh(
    dataset: DerivedDataset<Target>,
    answer: Reads<Target>,
    refresh: (leavesForeignRow: () => void) => Promise<void>,
  ): Promise<void> {
    const left = { foreignRow: false };
    const leavesForeignRow = () => {
      left.foreignRow = true;
    };
    const [name] = dataset.relations;
    if (name === undefined) {
      await refresh(leavesForeignRow);
      return;
    }
    const names = answer.kind === 'known' ? answer.names : null;
    const store = dataset.into.lineage();
    const key = (relation: string) => store.key(relation);
    const recorded = { dataset: name, relations: dataset.relations };
    const defining = Promise.allSettled([
      names === null ? null : dataset.definition(),
    ]);
    let open = this.#openByTarget.get(dataset.into);
    let rows: LineageRow[];
    try {
      if (open === undefined) {
        open = this.#opened.use(await store.open(this.#signal));
        this.#openByTarget.set(dataset.into, open);
      }
      rows = await open.read(this.#signal);
    } catch (error) {
      // A host can dispose what its rule uses as soon as the run ends.
      await defining;
      throw error;
    }
    const [defined] = await defining;
    // The refresh meets the error of a definition too, and records it.
    const definition = defined.status === 'fulfilled' ? defined.value : null;
    const declared = this.#datasets
      .filter(({ into }) => into === dataset.into)
      .flatMap(({ relations }) =>
        relations.slice(0, 1).map((first) => ({ dataset: first, relations })),
      );
    const made = (now: readonly LineageRow[]): RecordedLineage => ({
      ...recorded,
      ...(names === null
        ? notKnown
        : lineage({ name, names, definition, declared, rows: now, key })),
    });
    const before = made(rows);
    const unchanged = rows.some((row) => isDeepStrictEqual(row, before));
    if (!unchanged)
      await open.change(
        (now) => [
          { ...recorded, ...notKnown },
          ...outdated(recorded, now, key),
        ],
        this.#signal,
      );
    await refresh(leavesForeignRow);
    if (this.#signal?.aborted === true) return;
    if (unchanged && (!left.foreignRow || before.fingerprint === null)) return;
    await open.change((now) => {
      const after = made(now);
      if (left.foreignRow)
        return [
          { ...after, fingerprint: null },
          ...outdated(recorded, now, key),
        ];
      // A dataset below that changed during the refresh: nothing tells which of
      // its rows the refresh read.
      return [
        after.reads === null || after.fingerprint === before.fingerprint
          ? after
          : { ...after, fingerprint: null },
      ];
    }, this.#signal);
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.#opened.disposeAsync();
  }
}

const byKey = (
  rows: readonly LineageRow[],
  key: (name: string) => string,
): ReadonlyMap<string, LineageRow> =>
  new Map(rows.map((row) => [key(row.dataset), row]));

// The rows of the other datasets that read the one that made makes, at any
// depth, with no fingerprint: also of one that read its relation while that was
// a table of the host.
function outdated(
  made: { readonly dataset: string; readonly relations: readonly string[] },
  rows: readonly LineageRow[],
  key: (name: string) => string,
): RecordedLineage[] {
  const own = new Set(made.relations.map(key));
  const known = new Map<string, DerivedLineage>([
    ...byKey(rows, key),
    ...own.values().map((relation) => [relation, notKnown] as const),
  ]);
  return rows.flatMap((row) =>
    row.reads === null ||
    key(row.dataset) === key(made.dataset) ||
    withAllBelow(known, row.reads, key).isDisjointFrom(own)
      ? []
      : [{ ...row, fingerprint: null }],
  );
}

// What the dataset called name is made from, as rows have what is below it. Its
// fingerprint is null while one below it is, while the dataset reads itself
// through others, and while a name can be a relation of a dataset of which the
// store cannot tell what it makes.
function lineage({
  name,
  names,
  definition,
  declared,
  rows,
  key,
}: {
  readonly name: string;
  readonly names: readonly string[];
  readonly definition: string | null;
  readonly declared: readonly Pick<RecordedLineage, 'dataset' | 'relations'>[];
  readonly rows: readonly LineageRow[];
  readonly key: (name: string) => string;
}): DerivedLineage {
  const makers = new Map(
    [...rows, ...declared].flatMap(({ dataset, relations }) =>
      [dataset, ...(relations ?? [])].map(
        (relation) => [key(relation), dataset] as const,
      ),
    ),
  );
  const below = new Map(
    names
      .map((relation) => makers.get(key(relation)) ?? relation)
      .map((read) => [key(read), read] as const)
      .toSorted(([one], [other]) => (one < other ? -1 : 1)),
  );
  const reads = [...below.values()];
  const known = byKey(rows, key);
  const told = new Set(declared.map(({ dataset }) => key(dataset)));
  const hidden = rows.some(
    ({ dataset, relations }) => relations === null && !told.has(key(dataset)),
  );
  const hashed = below
    .keys()
    .map((read) =>
      makers.has(read)
        ? { name: read, fingerprint: known.get(read)?.fingerprint ?? null }
        : { name: read },
    )
    .toArray();
  return {
    reads,
    fingerprint:
      definition === null ||
      withAllBelow(known, reads, key).has(key(name)) ||
      (hidden && hashed.some((read) => !('fingerprint' in read)))
        ? null
        : lineageFingerprint(definition, hashed),
  };
}
