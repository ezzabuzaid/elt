import type { Engine } from '@zukhruf/checkpoint';

import { errorMessage } from '../state/sync-history.ts';
import type { Claim } from './claim.ts';
import type { PipelineClock } from './clock.ts';
import type { ConfiguredCopy, ConnectionCopy } from './configured-copy.ts';
import type { LineageStore } from './derived-lineage.ts';
import type { Destinations } from './destination.ts';
import type { FailureType } from './source.ts';
import type { Target as DestinationTarget } from './target.ts';

// Why the pipeline refreshes: a copy committed while its pass reads, the
// passes ended, or a clear emptied copies. A commit refresh catches up with new
// and changed inputs; a pass refresh also tries again what failed, as a refresh
// after a pass did before commits asked for refreshes, so a failing input is
// tried at most once a pass. tried holds, for this dataset and only until the
// passes ended, the keys that commit refreshes of these passes tried: a commit
// refresh adds to it, and the pass refresh leaves them for the next pass.
// A clear refresh only removes: the dataset keeps nothing that it made of what
// the copies held, nor does its history, and it calls no model. The next run
// makes what an input that stays still needs (ADR 0063).
// A refresh calls leavesForeignRow when it leaves a stored row that another
// definition of the dataset may have made, so the pipeline records no
// fingerprint of the dataset (ADR 0065).
// Each write of a refresh checks claim in its own transaction. The claim of a
// clear holds nothing, since a clear takes no dataset.
export type RefreshTrigger = { readonly claim: Claim } & (
  | {
      readonly kind: 'commit';
      readonly tried: Set<string>;
      readonly leavesForeignRow: () => void;
    }
  | {
      readonly kind: 'pass';
      readonly tried: ReadonlySet<string>;
      readonly leavesForeignRow: () => void;
    }
  | { readonly kind: 'clear' }
);

// Why a refresh makes data: every reason but a clear, which only removes.
export type MakingTrigger = Exclude<RefreshTrigger, { readonly kind: 'clear' }>;

// A dataset failure that a watch gives beside its passes: the derived dataset
// that started to fail, and its own error, such as SQL its store refuses.
export type DatasetFailure = {
  readonly kind: 'refresh';
  readonly dataset: string;
  readonly error: unknown;
};

// A dataset's own failure, such as SQL its store refuses, named for whoever
// reads it in a log: the cause alone, such as "no such column: x", does not say
// which dataset of the pipeline failed. circle names the datasets that read
// each other, as far as their stores tell, when the pipeline had to refresh
// this one before one that it reads. The text of a store can end with a full
// stop of its own, as SQL Server's does. copies is the text of the copies that
// failed in the same run. It comes first, since one of them can be why.
export class DerivedDatasetError extends Error {
  override name = 'DerivedDatasetError';
  readonly dataset: string;
  readonly circle: readonly string[] | undefined;

  constructor(
    dataset: string,
    cause: unknown,
    circle: readonly string[] | undefined,
    copies?: string,
  ) {
    const failed = `Derived dataset ${dataset} failed: ${errorMessage(cause)}`;
    super(
      sentences(
        copies,
        failed,
        circle &&
          `The datasets read each other in a circle: ${circle.join(' -> ')}`,
      ),
      { cause },
    );
    this.dataset = dataset;
    this.circle = circle;
  }
}

// The texts that are there, each but the last with an end of a sentence.
function sentences(...texts: readonly (string | undefined)[]): string {
  return texts
    .filter((text) => text !== undefined)
    .map((text, index, { length }) =>
      index === length - 1 ? text : text.trimEnd().replace(/(?<![.!?])$/, '.'),
    )
    .join(' ');
}

// The dataset failures of a run in which more than one derived dataset
// failed, in declared order; cause is the first. copies is as in a
// DerivedDatasetError.
export class DerivedDatasetsError extends AggregateError {
  override name = 'DerivedDatasetsError';
  declare readonly errors: DerivedDatasetError[];

  constructor(
    errors: readonly [
      DerivedDatasetError,
      DerivedDatasetError,
      ...DerivedDatasetError[],
    ],
    copies?: string,
  ) {
    super(
      errors,
      sentences(copies, errors.map(({ message }) => message).join('; ')),
      { cause: errors[0] },
    );
  }
}

// The derived datasets that a dataset reads, as its store can tell now:
// - known: all of them, and in names each relation that it reads itself in the
//   store that it writes, also a table that a copy loads. A dataset that the
//   store recorded stands for itself there, and what is below it is not named,
//   also when among does not have it. names is null when it reads a derived
//   dataset of another store, of which a name says nothing in its own store.
// - missing: a relation that it reads is not there yet, which maker makes, or
//   no dataset that the store knows of when maker is undefined.
// - unknown: the store gives no hint, such as while a column that it reads is
//   not there yet or while the store cannot be reached.
export type Reads<Target extends DestinationTarget> =
  | {
      readonly kind: 'known';
      readonly datasets: readonly DerivedDataset<Target>[];
      readonly names: readonly string[] | null;
    }
  | {
      readonly kind: 'missing';
      readonly maker: DerivedDataset<Target> | undefined;
    }
  | { readonly kind: 'unknown' };

// The answer of a dataset that knows its inputs, each some relations in the
// store that into writes, as a View is one: the datasets of among that make
// one of them, and the names of all. The outer into is the dataset's own. tables
// names what copies load, which counts as no input, since
// a dataset can have the name of a table of another store.
// sameStore tells whether a dataset writes the store of an input,
// and key gives the form that two names share when the store takes them for
// one, as Identifiers.key does.
export function knownReads<
  Target extends DestinationTarget,
  Into extends Destinations<Target>[Engine],
>({
  into: own,
  inputs,
  tables = [],
  among,
  sameStore,
  key,
}: {
  readonly into: Into;
  readonly inputs: readonly {
    readonly into: Into;
    readonly relations: readonly string[];
  }[];
  readonly tables?: readonly string[];
  readonly among: readonly DerivedDataset<Target>[];
  readonly sameStore: (
    destination: Destinations<Target>[Engine],
    into: Into,
  ) => boolean;
  readonly key: (name: string) => string;
}): Extract<Reads<Target>, { readonly kind: 'known' }> {
  const datasets = among.filter((dataset) => {
    const made = new Set(dataset.relations.map((name) => key(name)));
    return inputs.some(
      ({ into, relations }) =>
        sameStore(dataset.into, into) &&
        relations.some((name) => made.has(key(name))),
    );
  });
  return {
    kind: 'known',
    datasets,
    names: inputs.every(({ into }) => sameStore(own, into))
      ? [...inputs.flatMap(({ relations }) => relations), ...tables]
      : null,
  };
}

// A destination that derived datasets can write: its store keeps what each one
// is made from.
export type DerivedDestination<Target extends DestinationTarget> =
  Destinations<Target>[Engine] & { lineage(): LineageStore };

// Data a pipeline keeps in step with what its copies load, and can always
// rebuild from it (Kleppmann's derived data; Estuary's derivations), such as a
// view over loaded tables or the text of the files a copy stored. Each kind
// owns how it makes its data; the pipeline owns when: in the background after
// each commit of a copy, after each pass of a watch, and after the passes of a
// run. A refresh can run while a copy loads, so it reads only what committed.
export abstract class DerivedDataset<Target extends DestinationTarget> {
  abstract readonly name: string;

  // Each relation that a refresh makes for readers and for the datasets that
  // read it, as its store names it, with its schema where the store has
  // schemas; a View that reads one waits while it is not there. Empty for a
  // dataset that makes none. The first one is the name of the dataset in
  // derived_status and derived_lineage.
  abstract readonly relations: readonly string[];

  // The destination that a refresh writes, whose store holds the relations: a
  // relation is a name in a store, so two datasets can each make a notes.
  abstract readonly into: DerivedDestination<Target>;

  // What decides the rows of the dataset beside the rows that it reads, such as
  // the SQL of a view: text that is the same only while the same inputs give the
  // same rows. computedDefinition gives it for a dataset that a rule makes.
  abstract definition(): Promise<string>;

  // Refuses, without I/O, a declaration that the pipeline's copies cannot
  // feed. copies holds each copy that the pipeline declares, and configured
  // those whose streams this run knows: a copy that is only in copies fails
  // alone, so its absence from configured refuses nothing (ADR 0048).
  validate(_options: {
    readonly copies: readonly ConnectionCopy<Target>[];
    readonly configured: readonly ConfiguredCopy<Target>[];
  }): void {}

  // The datasets of among whose relations this one reads, so the pipeline
  // refreshes it after them (ADR 0060). among holds each dataset that the
  // pipeline refreshes, this one and each member of a composite too. A dataset
  // of among makes a relation that this one reads when it writes the store
  // that this one reads and the name is the same there, both as that store
  // tells. A dataset too many costs no right order. One too few in a known
  // answer can, so an answer that can lack one is unknown. The pipeline keeps a
  // known answer. It asks again after a missing one once the maker refreshed,
  // and after an unknown one before it refreshes the dataset, if another one
  // refreshed since. A failure of the store is unknown too: the refresh meets
  // it and fails the dataset alone, while an error that reads throws stops the
  // run or the watch.
  abstract reads(options: {
    readonly among: readonly DerivedDataset<Target>[];
    readonly signal?: AbortSignal;
  }): Promise<Reads<Target>>;

  // Brings the data in step with what the copies committed; safe to repeat.
  // A failure here is the dataset's own, such as SQL its store refuses, which
  // the dataset records as failed in its derived status; a rule that fails on
  // one input records that on the input's row instead.
  // copies holds each copy that the pipeline declares, in declared order,
  // also one that this run could not configure: its table keeps what earlier
  // runs loaded, or is not there yet.
  // earlier holds the derived datasets that this refresh follows, in the
  // order they refreshed in, so a dataset that reads one of them can tell an input
  // that is still waiting from one the pipeline never makes. trigger says why
  // the pipeline refreshes. clock is the pipeline's, which tells the time
  // of each change the refresh makes.
  abstract refresh(options: {
    readonly copies: readonly ConnectionCopy<Target>[];
    readonly clock: PipelineClock;
    readonly earlier: readonly DerivedDataset<Target>[];
    readonly signal?: AbortSignal;
    readonly trigger: RefreshTrigger;
  }): Promise<void>;

  // Records in the derived status of the dataset that the pipeline did not
  // refresh it, since by, the name of a dataset, failed and this one reads it,
  // also through others (ADR 0061). It leaves the data as the last refresh left
  // it. The pipeline calls it once for a cause, and again at the next refresh
  // when it rejected, which fails nothing. The write checks claim, as each write
  // of a refresh does.
  abstract skip(options: {
    readonly by: string;
    readonly claim: Claim;
    readonly clock: PipelineClock;
    readonly signal?: AbortSignal;
  }): Promise<void>;

  // What kind of failure an error of refresh is, as the store that the
  // dataset writes tells it: transient for one that heals by itself, such as
  // a warehouse it could not reach, which the pipeline tries again on the
  // back-off of its retries; config and system fail the dataset until the
  // next pass (ADR 0043).
  abstract failureType(error: unknown): FailureType;
}
