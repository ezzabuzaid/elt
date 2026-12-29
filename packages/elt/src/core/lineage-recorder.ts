import { hash, randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';

import { Claim } from './claim.ts';
import type { DerivedDataset, Reads } from './derived-dataset.ts';
import {
  type DerivedLineage,
  type LineageRow,
  type OpenLineage,
  type RecordedLineage,
  type Taken,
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
  readonly #taken: Map<DerivedDataset<Target>, Taken>;
  readonly #signal: AbortSignal | undefined;

  constructor({
    datasets,
    taken,
    signal,
  }: {
    datasets: readonly DerivedDataset<Target>[];
    // What the run or the watch took, which outlives this recorder.
    taken: Map<DerivedDataset<Target>, Taken>;
    signal: AbortSignal | undefined;
  }) {
    this.#datasets = datasets;
    this.#taken = taken;
    this.#signal = signal;
  }

  // Runs refresh, which refreshes dataset. When dataset is made from something
  // else than its row says, this run claims it: the row and those of the datasets
  // above it are not known from before the refresh until each one ended, so a
  // process that stops in between leaves no row that is wrong. Each change regards
  // the rows of its own transaction, since another pipeline can write them during
  // a round. Rejects with TakenError once another definition took the dataset, or
  // one below it, after this run did.
  // refresh gets the claim, which each of its writes checks, and calls
  // leavesForeignRow as a RefreshTrigger says. earlier has the datasets that the
  // order gave before dataset.
  async refresh(
    dataset: DerivedDataset<Target>,
    {
      answer,
      earlier,
    }: {
      readonly answer: Reads<Target>;
      readonly earlier: readonly DerivedDataset<Target>[];
    },
    refresh: (claim: Claim, leavesForeignRow: () => void) => Promise<void>,
  ): Promise<void> {
    const left = { foreignRow: false };
    const leavesForeignRow = () => {
      left.foreignRow = true;
    };
    const [name] = dataset.relations;
    if (name === undefined) {
      await refresh(
        this.#claimOf(dataset, () => true, null),
        leavesForeignRow,
      );
      return;
    }
    const names = answer.kind === 'known' ? answer.names : null;
    const store = dataset.into.lineage();
    const key = (relation: string) => store.key(relation);
    const recorded = { dataset: name, relations: dataset.relations };
    const defining = Promise.allSettled([dataset.definition()]);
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
    const text = defined.status === 'fulfilled' ? defined.value : null;
    // While the dataset cannot tell its definition, this run keeps the one that
    // it took: a null in its place would let an older run take the dataset back.
    const definition =
      text === null
        ? (this.#taken.get(dataset)?.definition ?? null)
        : hash('sha256', text);
    const declared = this.#datasets
      .filter(({ into }) => into === dataset.into)
      .flatMap(({ relations }) =>
        relations.slice(0, 1).map((first) => ({ dataset: first, relations })),
      );
    // What the rows of now make of dataset. claims has the claim of each dataset
    // below it, at any depth, since one that was made twice in between can have
    // the fingerprint that it had.
    const made = (now: readonly LineageRow[]) => {
      const known = byKey(now, key);
      const is: DerivedLineage =
        names === null
          ? notKnown
          : lineage({
              name,
              names,
              definition: text,
              declared,
              rows: now,
              key,
            });
      const below = belowHere({
        dataset,
        reads: is.reads,
        earlier,
        known,
        key,
      });
      const claimNow = this.#claimOf(
        dataset,
        (first) => below.has(key(first)),
        definition,
      );
      claimNow.check(
        new Map(
          claimNow.datasets.map((at) => [
            at,
            known.get(key(at))?.taken?.definition ?? null,
          ]),
        ),
      );
      return {
        row: known.get(key(name)),
        is,
        below,
        claims: new Map(
          below.values().map((at) => [at, known.get(at)?.taken?.claim]),
        ),
      };
    };
    const claim = (now: readonly LineageRow[]) => {
      const before = made(now);
      const { row } = before;
      if (row?.taken?.definition === definition) {
        const { taken } = row;
        const says = (is: DerivedLineage) =>
          isDeepStrictEqual(row, { ...recorded, ...is, taken });
        const unchanged = says(before.is);
        // A claim of the same definition that is not recorded yet is this run's
        // too, so neither run undoes the record of the other. Not while this
        // run cannot tell its definition: it can make rows of another one.
        if (unchanged || (text !== null && says(notKnown)))
          return { before, unchanged, taken, writes: [] };
      }
      const taken: Taken = { definition, claim: randomUUID() };
      return {
        before,
        unchanged: false,
        taken,
        writes: [
          { ...recorded, ...notKnown, taken },
          ...outdated(recorded, now, key),
        ],
      };
    };
    let claimed = claim(rows);
    if (claimed.writes.length > 0)
      await open.change((now) => {
        claimed = claim(now);
        return claimed.writes;
      }, this.#signal);
    const { before, unchanged, taken } = claimed;
    this.#taken.set(dataset, taken);
    await refresh(
      this.#claimOf(
        dataset,
        (first) => before.below.has(key(first)),
        definition,
      ),
      leavesForeignRow,
    );
    if (this.#signal?.aborted === true) return;
    if (unchanged && (!left.foreignRow || before.is.fingerprint === null))
      return;
    await open.change((now) => {
      const { row, is, claims } = made(now);
      // The run that claimed it since records it.
      if (row?.taken?.claim !== taken.claim) return [];
      // A dataset below that changed during the refresh: nothing tells which of
      // its rows the refresh read.
      if (
        !left.foreignRow &&
        is.fingerprint === before.is.fingerprint &&
        isDeepStrictEqual(claims, before.claims)
      )
        return [{ ...recorded, ...is, taken }];
      // Another run of this claim recorded it meanwhile.
      if (!unchanged && row.fingerprint !== null) return [];
      return [
        { ...recorded, ...is, fingerprint: null, taken },
        ...outdated(recorded, now, key),
      ];
    }, this.#signal);
  }

  // Runs skip, which records that the pipeline skipped dataset, with the claim of
  // what this run took of it and of what is below it. It claims nothing, since a
  // skipped dataset keeps what it was made from.
  async skip(
    dataset: DerivedDataset<Target>,
    {
      answer,
      earlier,
    }: {
      readonly answer: Reads<Target>;
      readonly earlier: readonly DerivedDataset<Target>[];
    },
    skip: (claim: Claim) => Promise<void>,
  ): Promise<void> {
    if (dataset.relations.length === 0) {
      await skip(this.#claimOf(dataset, () => true, null));
      return;
    }
    const store = dataset.into.lineage();
    const key = (relation: string) => store.key(relation);
    let open = this.#openByTarget.get(dataset.into);
    if (open === undefined) {
      open = this.#opened.use(await store.open(this.#signal));
      this.#openByTarget.set(dataset.into, open);
    }
    const below = belowHere({
      dataset,
      reads: answer.kind === 'known' ? answer.names : null,
      earlier,
      known: byKey(await open.read(this.#signal), key),
      key,
    });
    await skip(this.#claimOf(dataset, (first) => below.has(key(first)), null));
  }

  // The claim of what this run took of dataset, whose definition is definition
  // now, and of the datasets that isBelow tells by their first relation. One of
  // those that it took with no known definition is left out: dataset reads its
  // rows, and does not write them.
  #claimOf(
    dataset: DerivedDataset<Target>,
    isBelow: (first: string) => boolean,
    definition: string | null,
  ): Claim {
    return new Claim({
      dataset: dataset.name,
      held: [...this.#taken].flatMap(([of, taken]) => {
        const own = of === dataset;
        const [first] = of.relations;
        if (
          of.into !== dataset.into ||
          first === undefined ||
          !(own || isBelow(first))
        )
          return [];
        const definitions = [
          taken.definition,
          ...(own ? [definition] : []),
        ].filter((known) => known !== null);
        return own || definitions.length > 0
          ? [{ name: of.name, dataset: first, definitions }]
          : [];
      }),
    });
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

// The keys of the datasets below dataset, at any depth. While nothing tells what
// one of them reads, or dataset itself, such as of one that another run makes
// now, dataset can read each dataset of earlier.
function belowHere<Target extends DestinationTarget>({
  dataset,
  reads,
  earlier,
  known,
  key,
}: {
  readonly dataset: DerivedDataset<Target>;
  readonly reads: readonly string[] | null;
  readonly earlier: readonly DerivedDataset<Target>[];
  readonly known: ReadonlyMap<string, LineageRow>;
  readonly key: (name: string) => string;
}): ReadonlySet<string> {
  const below = withAllBelow(known, reads ?? [], key);
  if (
    reads !== null &&
    below.values().every((at) => known.get(at)?.reads !== null)
  )
    return below;
  return below.union(
    new Set(
      earlier
        .filter(({ into }) => into === dataset.into)
        .flatMap(({ relations }) => relations.slice(0, 1))
        .map(key),
    ),
  );
}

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
