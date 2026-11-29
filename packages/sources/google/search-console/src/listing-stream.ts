import { ClosedWorld } from '@zukhruf/snapshot-differential';

import {
  type CopyConfiguration,
  type Partition,
  type PartitionStates,
  type SourceMessage,
  diffSnapshot,
  validateRecords,
} from '@eltjs/elt';

import type { SearchConsoleScan } from './search-console-scan.ts';
import {
  SearchConsoleStream,
  type StreamDefinition,
} from './search-console-stream.ts';

// A stream Google returns whole on every read, so an incremental copy diffs
// each read with the previous snapshot and deletes the rows it lost.
export abstract class ListingStream extends SearchConsoleStream {
  constructor(definition: StreamDefinition) {
    super(definition, ['full_refresh', 'incremental']);
  }

  async *extract(
    configuration: CopyConfiguration,
    _state: unknown,
    partition: Partition | null,
    scan: SearchConsoleScan,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncGenerator<SourceMessage> {
    const rows = await this.list(partition, scan, signal);
    yield* diffSnapshot(
      configuration,
      validateRecords(this.stream, rows, 'Search Console'),
      states,
      { policy: new ClosedWorld(), signal },
    );
  }

  protected abstract list(
    partition: Partition | null,
    scan: SearchConsoleScan,
    signal: AbortSignal | undefined,
  ): Promise<Record<string, unknown>[]>;
}
