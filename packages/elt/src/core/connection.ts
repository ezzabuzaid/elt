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

  // Configures each copy with the stream of its name in catalog, what the
  // source discovered at the start of the run, as Airbyte's platform builds
  // the configured catalog of a job from the connection's selection and the
  // discovered catalog. Refuses, without I/O, a copy whose stream the catalog
  // does not hold, and one that its stream, its source or its destination
  // cannot take.
  configure(catalog: Catalog): readonly ConfiguredCopy<Target>[] {
    // One read routes messages and states by stream, as Airbyte's configured
    // catalog lists each stream once.
    const streams = this.steps.map((copy) => copy.from.name);
    if (new Set(streams).size !== streams.length)
      throw new TypeError(`Connection ${this.name} copies each stream once`);
    return Object.freeze(
      this.steps.map((copy) => {
        const configuration = new CopyConfiguration(
          catalog.get(copy.from.name),
          copy.modes,
          copy.to.fileReads,
        );
        this.source.validate(configuration);
        this.destination.validate(configuration, copy.to);
        if (configuration.syncMode === 'incremental' && copy.id === undefined)
          throw new TypeError('Incremental copies require a stable id');
        return Object.freeze({ connection: this, copy, configuration });
      }),
    );
  }
}
