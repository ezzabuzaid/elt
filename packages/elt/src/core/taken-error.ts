// Another definition of a derived dataset took it from this run, as a newer
// producer of Kafka fences an older one: the run whose first claim is later wins,
// and the older one writes no more. A host finds it as it finds the error of the
// store: it walks cause while it is a DerivedDatasetError, since a composite adds
// one for its member. No status tells it, since the status is of the run that
// took the dataset.
export class TakenError extends Error {
  override readonly name = 'TakenError';
  // The dataset that was taken: the refused one, or one that it reads.
  readonly dataset: string;
  // transient while this run could not tell its own definition, so the taker can
  // have the same one: the pipeline tries again, and asks for it again.
  readonly type: 'config' | 'transient';

  constructor(refused: string, dataset: string, type: 'config' | 'transient') {
    const said =
      dataset === refused
        ? `A later run with another definition took ${dataset}`
        : `It reads ${dataset}, or can read it, and a later run with another definition took that`;
    super(
      type === 'transient'
        ? `Another run took ${dataset} while this run could not tell its own definition of it, so this run writes no more to it until it can.`
        : `${said}, so this run writes no more to it. Run one version of the pipeline on this store. To take the ${dataset === refused ? 'dataset' : 'datasets'} back, start this version again.`,
    );
    this.dataset = dataset;
    this.type = type;
  }
}
