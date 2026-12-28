import { setImmediate } from 'node:timers/promises';

import {
  CompositeDataset,
  type DeclaredDataset,
  declaredMembers,
} from './composite-dataset.ts';
import type { DerivedDataset, Reads } from './derived-dataset.ts';
import type { Target as DestinationTarget } from './target.ts';

// A member of a declared dataset, and its answer, which can name members of the
// same composite.
type MemberReads<Target extends DestinationTarget> = {
  readonly member: DerivedDataset<Target>;
  readonly reads: Reads<Target>;
};

// What a declared dataset reads: the declared datasets that it told of so far,
// and whether it told of all. Of a composite, a member can tell while another
// one cannot yet.
type NodeReads<Target extends DestinationTarget> = {
  readonly datasets: ReadonlySet<DeclaredDataset<Target>>;
  readonly complete: boolean;
};

// The next declared dataset of an order. circle names the datasets that read
// each other when the order gives it while it waits for one of them.
type Next<Target extends DestinationTarget> = {
  readonly dataset: DeclaredDataset<Target>;
  readonly circle: readonly string[] | undefined;
};

// A dataset that an order gives. members gives its members in refresh order,
// and the caller refreshes each one before it asks for the next, since a member
// can read what the one before it made. It ends when the signal of the order
// stops it.
type Given<Target extends DestinationTarget> = Next<Target> & {
  readonly members: AsyncIterable<MemberReads<Target>>;
};

// Which answers to ask for again when a refresh can have changed them: missing
// ones, unknown ones too, or the one of a dataset whose turn it is.
type Again = 'missing' | 'unknown' | 'turn';

// What one order did so far: the datasets, each member of a composite by itself,
// that it gave and the caller then refreshed, and the last answer of each
// dataset that could not tell all, with how many had refreshed when it gave it,
// and whether it was asked twice.
type Progress<Target extends DestinationTarget> = {
  readonly refreshed: DerivedDataset<Target>[];
  readonly answers: Map<
    DerivedDataset<Target>,
    {
      readonly reads: Reads<Target>;
      readonly after: number;
      readonly twice: boolean;
    }
  >;
};

// The declared datasets of a pipeline and what each one reads, which gives the
// order they refresh in. A composite is one node: it reads what its members
// read outside it. The graph holds no state of a run, as the graph object of
// dbt, SQLMesh and Spark holds none. What a dataset reads does not change
// while the process runs, so an answer that is known is kept, and only another
// one is asked for again (ADR 0060).
export class DerivedGraph<Target extends DestinationTarget> {
  // In declared order.
  readonly datasets: readonly DeclaredDataset<Target>[];
  // The declared dataset of each dataset that the pipeline refreshes.
  readonly #nodes: ReadonlyMap<DerivedDataset<Target>, DeclaredDataset<Target>>;
  readonly #known = new Map<DerivedDataset<Target>, Reads<Target>>();

  constructor({ datasets }: { datasets: readonly DeclaredDataset<Target>[] }) {
    this.datasets = datasets;
    this.#nodes = new Map(
      datasets.flatMap((dataset) =>
        declaredMembers(dataset).map((member) => [member, dataset] as const),
      ),
    );
  }

  // Each dataset once. A list in a right order gives none before one that it
  // really reads, whatever links too many the datasets tell, since a store
  // infers what SQL reads. The caller refreshes each one before it asks for
  // the next, since a refresh can make what a later dataset needs to tell what
  // it reads. It ends when signal stops it between two questions or in one,
  // and gives no dataset after the stop, also when it had nothing to ask.
  async *order(
    signal: AbortSignal | undefined,
  ): AsyncGenerator<Given<Target>, void, undefined> {
    const progress: Progress<Target> = { refreshed: [], answers: new Map() };
    const left = new Set(this.datasets);
    try {
      for (;;) {
        const next = await this.#next(left, progress, signal);
        if (next === undefined || signal?.aborted === true) return;
        left.delete(next.dataset);
        yield {
          ...next,
          members: this.#members(next.dataset, progress, signal),
        };
      }
    } catch (error) {
      if (signal?.aborted !== true) throw error;
    }
  }

  async *#members(
    dataset: DeclaredDataset<Target>,
    progress: Progress<Target>,
    signal: AbortSignal | undefined,
  ): AsyncGenerator<MemberReads<Target>, void, undefined> {
    try {
      for (const member of declaredMembers(dataset)) {
        yield {
          member,
          reads: await this.#answer(member, progress, 'turn', signal),
        };
        progress.refreshed.push(member);
      }
    } catch (error) {
      if (signal?.aborted !== true) throw error;
    }
  }

  // The first dataset of the list that told all and whose reads have
  // refreshed, once those that could not tell were asked again when there was
  // none; else the first one of the list. In a right list both are safe: what a
  // dataset told holds all that it really reads, and what the first one really
  // reads is not left. So no other one that cannot tell goes before the first.
  async #next(
    left: ReadonlySet<DeclaredDataset<Target>>,
    progress: Progress<Target>,
    signal: AbortSignal | undefined,
  ): Promise<Next<Target> | undefined> {
    const answers = new Map<DeclaredDataset<Target>, NodeReads<Target>>();
    for (const again of ['missing', 'unknown'] as const)
      for (const dataset of left) {
        const reads = await this.#reads(dataset, progress, again, signal);
        if (reads.complete && reads.datasets.isDisjointFrom(left))
          return { dataset, circle: undefined };
        answers.set(dataset, reads);
      }
    // In the order of the list.
    const [first] = answers;
    if (first === undefined) return undefined;
    const [dataset] = first;
    const waiting = new Map(
      [...answers]
        .map(([reader, { datasets }]) => [reader, datasets] as const)
        .filter(([, datasets]) => !datasets.isDisjointFrom(left)),
    );
    return { dataset, circle: circle(dataset, waiting) };
  }

  // What a member of a composite reads of the composite is no input of it:
  // its members refresh in their own order (ADR 0034).
  async #reads(
    dataset: DeclaredDataset<Target>,
    progress: Progress<Target>,
    again: Again,
    signal: AbortSignal | undefined,
  ): Promise<NodeReads<Target>> {
    const datasets = new Set<DeclaredDataset<Target>>();
    let complete = true;
    for (const member of declaredMembers(dataset)) {
      const reads = await this.#answer(member, progress, again, signal);
      if (reads.kind !== 'known') complete = false;
      for (const read of told(reads)) {
        const node = this.#nodes.get(read);
        if (
          node !== undefined &&
          !(node === dataset && node instanceof CompositeDataset)
        )
          datasets.add(node);
      }
    }
    return { datasets, complete };
  }

  // The answer that dataset gave, or a new one when it gave none or when a
  // refresh since then can have changed it: for missing the one of its maker,
  // for unknown any. An unknown one is asked again once in an order, and once
  // more at its turn, so the questions grow with the datasets and not with
  // their square. The turn of the event loop before each question lets a stop
  // in, since a store such as SQLite answers in the turn that asks it.
  async #answer(
    dataset: DerivedDataset<Target>,
    progress: Progress<Target>,
    again: Again,
    signal: AbortSignal | undefined,
  ): Promise<Reads<Target>> {
    const known = this.#known.get(dataset);
    if (known !== undefined) return known;
    const { refreshed, answers } = progress;
    const given = answers.get(dataset);
    if (given !== undefined) {
      const since = refreshed.slice(given.after);
      const changed =
        given.reads.kind === 'missing'
          ? told(given.reads).some((maker) => since.includes(maker))
          : since.length > 0 &&
            (again === 'turn' || (again === 'unknown' && !given.twice));
      if (!changed) return given.reads;
    }
    await setImmediate();
    signal?.throwIfAborted();
    const reads = await dataset.reads({
      among: [...this.#nodes.keys()],
      signal,
    });
    if (reads.kind === 'known') this.#known.set(dataset, reads);
    else
      answers.set(dataset, {
        reads,
        after: refreshed.length,
        twice: given?.reads.kind === 'unknown',
      });
    return reads;
  }
}

// The datasets that an answer tells of.
export function told<Target extends DestinationTarget>(
  reads: Reads<Target>,
): readonly DerivedDataset<Target>[] {
  switch (reads.kind) {
    case 'known':
      return reads.datasets;
    case 'missing':
      return reads.maker === undefined ? [] : [reads.maker];
    case 'unknown':
      return [];
  }
}

// The names of the circle that a walk from first comes to over the datasets that
// wait for another one, or undefined when it comes to one that does not.
function circle<Target extends DestinationTarget>(
  first: DeclaredDataset<Target>,
  waiting: ReadonlyMap<
    DeclaredDataset<Target>,
    ReadonlySet<DeclaredDataset<Target>>
  >,
): readonly string[] | undefined {
  const path: DeclaredDataset<Target>[] = [];
  let next: DeclaredDataset<Target> | undefined = first;
  while (next !== undefined && !path.includes(next)) {
    path.push(next);
    next = waiting
      .get(next)
      ?.values()
      .find((read) => waiting.has(read));
  }
  if (next === undefined) return undefined;
  const names = path.slice(path.indexOf(next)).map(({ name }) => name);
  return [...names, next.name];
}
