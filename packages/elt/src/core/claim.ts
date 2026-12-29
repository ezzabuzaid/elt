import { TakenError } from './taken-error.ts';

// A dataset that the run took: its name, its name in derived_lineage, and each
// definition that the run gave it, since a rule can change its fingerprint while
// a watch runs. None while the run could not tell it.
type Held = {
  readonly name: string;
  readonly dataset: string;
  readonly definitions: readonly string[];
};

// The right of a run to write one derived dataset: it lasts until another
// definition takes the dataset, or one below it that this run took too. Each
// transaction that writes a row, a view, the status or the position of the
// dataset checks it first, on rows of derived_lineage that no other run can
// change until that transaction ends.
export class Claim {
  readonly #dataset: string;
  readonly #held: readonly Held[];

  constructor({
    dataset,
    held,
  }: {
    // The name of the dataset that the claim is for.
    readonly dataset: string;
    readonly held: readonly Held[];
  }) {
    this.#dataset = dataset;
    this.#held = held;
  }

  // The datasets of derived_lineage whose definition check asks for.
  get datasets(): readonly string[] {
    return this.#held.map(({ dataset }) => dataset);
  }

  // Throws TakenError once another definition took one of datasets. definitions
  // has the definition column of each of them that has a row. A null there is of a
  // run that could not tell its definition: it records no fingerprint, and can be
  // a run of the same version, so it takes nothing from this one.
  check(definitions: ReadonlyMap<string, string | null>): void {
    for (const { name, dataset, definitions: own } of this.#held) {
      const last = definitions.get(dataset);
      if (typeof last === 'string' && !own.includes(last))
        throw new TakenError(
          this.#dataset,
          name,
          own.length === 0 ? 'transient' : 'config',
        );
    }
  }
}
