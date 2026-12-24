import type { Engine } from '@zukhruf/checkpoint';

import type { Catalog } from './catalog.ts';
import type { ConfiguredCopy } from './configured-copy.ts';
import { CopyConfiguration } from './copy-configuration.ts';
import { Copy } from './copy.ts';
import type { Destinations } from './destination.ts';
import type { Source } from './source.ts';
import type { Target as DestinationTarget } from './target.ts';

// Airbyte's connection: one source's copies into one destination. Its name is
// what readers of sync history see, and the consumer group of its copies'
// checkpoints, which the destination keeps (ADR 0038): renaming it starts
// them over, as renaming a Kafka Connect connector does.
// A copy that a run cannot configure, and why: its stream is unknown, or
// does not support the copy's sync mode.
export type Unconfigured<Target extends DestinationTarget> = {
  readonly copy: Copy<Target>;
  readonly error: TypeError;
};

export class Connection<Target extends DestinationTarget> {
  readonly name: string;
  readonly source: Source;
  readonly destination: Destinations<Target>[Engine];
  readonly steps: readonly Copy<Target>[];

  constructor({
    name,
    source,
    destination,
    steps,
  }: {
    name: string;
    source: Source;
    destination: Destinations<Target>[Engine];
    steps: readonly Copy<NoInfer<Target>>[];
  }) {
    if (!name.trim() || name.includes('\0'))
      throw new TypeError('A connection requires a name');
    if (!steps.every((step) => step instanceof Copy))
      throw new TypeError('Connection steps must be Copy declarations');
    this.name = name;
    this.source = source;
    this.destination = destination;
    this.steps = Object.freeze([...steps]);
    Object.freeze(this);
  }

  // The name of each stream that it copies.
  get streams(): readonly string[] {
    return [...new Set(this.steps.map(({ from }) => from.name))];
  }

  // Configures each copy with the stream of its name in catalog, what the
  // source discovered at the start of the run, as Airbyte's platform builds
  // the configured catalog of a job from the connection's selection and the
  // discovered catalog. A copy whose stream the catalog does not hold, or
  // whose stream does not support its sync mode, is unconfigured: it fails
  // alone, as a table that a revoked grant hides does, since the source
  // describes its streams again each run and a stream can lose its key as its
  // upstream changes (ADR 0048). Refuses, without I/O, a copy that its
  // source or its destination cannot take.
  configure(catalog: Catalog): {
    readonly configured: readonly ConfiguredCopy<Target>[];
    readonly unconfigured: readonly Unconfigured<Target>[];
  } {
    // One read routes messages and states by stream, as Airbyte's configured
    // catalog lists each stream once.
    if (this.streams.length !== this.steps.length)
      throw new TypeError(`Connection ${this.name} copies each stream once`);
    const configured: ConfiguredCopy<Target>[] = [];
    const unconfigured: Unconfigured<Target>[] = [];
    for (const copy of this.steps) {
      const stream = catalog.streams.find(
        ({ name }) => name === copy.from.name,
      );
      if (stream === undefined) {
        unconfigured.push({
          copy,
          error: new TypeError(`Unknown stream: ${copy.from.name}`),
        });
        continue;
      }
      if (!stream.supportedSyncModes.includes(copy.modes.syncMode)) {
        unconfigured.push({
          copy,
          error: new TypeError(
            `Stream ${stream.name} does not support ${copy.modes.syncMode}`,
          ),
        });
        continue;
      }
      const configuration = new CopyConfiguration(
        stream,
        copy.modes,
        copy.to.fileReads,
      );
      this.source.validate(configuration);
      this.destination.validate(configuration, copy.to);
      if (configuration.syncMode === 'incremental' && copy.id === undefined)
        throw new TypeError('Incremental copies require a stable id');
      configured.push(Object.freeze({ connection: this, copy, configuration }));
    }
    return Object.freeze({
      configured: Object.freeze(configured),
      unconfigured: Object.freeze(unconfigured),
    });
  }
}
