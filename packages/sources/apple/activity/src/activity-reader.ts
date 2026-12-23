import type {
  CopyConfiguration,
  PartitionStates,
  SourceMessage,
  Stream,
} from '@eltjs/elt';
import type { BiomeStream } from '@eltjs/sdk-apple-biome';

import type { ActivityScan } from './activity-scan.ts';

// What the source needs from any activity stream: its description, the store
// it reads, and the messages one read yields for a copy. A Biome stream also
// names the Biome stream it reads, whose segments a watch fingerprints, and
// says whether its records are browsing history.
type Reader = {
  readonly name: string;
  // How long macOS keeps the stream's records; null when it keeps no history.
  readonly retentionDays: number | null;
  describe(): Stream;
  messages(
    configuration: CopyConfiguration,
    state: unknown,
    scan: ActivityScan,
    signal: AbortSignal | undefined,
    states: PartitionStates,
  ): AsyncIterable<SourceMessage>;
};

export type ActivityReader =
  | (Reader & {
      readonly store: 'biome';
      readonly biome: BiomeStream<unknown>;
      readonly browsing: boolean;
    })
  | (Reader & { readonly store: 'knowledge' | 'devices' });
