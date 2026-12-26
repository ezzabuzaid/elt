import { ConsumerGroup, type Engine } from '@zukhruf/checkpoint';

import type { PipelineClock } from './clock.ts';
import type { CopyConfiguration } from './copy-configuration.ts';
import type { Destinations } from './destination.ts';
import type { FileStorage } from './file-storage.ts';
import { fileScope } from './file-transfer.ts';
import type { Target as DestinationTarget } from './target.ts';
import type { Clearing } from './writer.ts';

// A field of a copy whose files a storage holds, by the storage's identity.
export type StoredFileField = {
  readonly field: string;
  readonly storage: string;
};

// What a destination records of a copy in the first commit of each load, so
// that it knows what the copy keeps once no host declares it: its connection,
// its stream, its writer, the location of its target, the relation that
// readers see, and its stored files (ADR 0064).
export type CopyRecord = {
  readonly connection: string;
  readonly stream: string;
  readonly writer: string;
  readonly location: string;
  readonly relation: string;
  readonly files: readonly StoredFileField[];
};

// The stored files of a copy, as its record names them.
export const storedFileFields = ({
  fileReads,
}: Pick<CopyConfiguration, 'fileReads'>): readonly StoredFileField[] =>
  fileReads.flatMap(({ name, file: { storage } }) =>
    storage === undefined ? [] : [{ field: name, storage: storage.identity }],
  );

// The stored files of a copy, read back from the JSON of its record.
export function readStoredFileFields(
  stored: unknown,
): readonly StoredFileField[] {
  if (!Array.isArray(stored))
    throw new TypeError('The record of a copy lists its stored files');
  return stored.map((file: unknown) => ({
    field: String(Reflect.get(Object(file), 'field')),
    storage: String(Reflect.get(Object(file), 'storage')),
  }));
}

// A copy that a connection loaded and that no copy of a pipeline declares:
// the connection's source dropped the stream, or the host removed the copy.
// Pipeline.retired gives it, and Pipeline.drop removes what it left.
export class RetiredCopy<Target extends DestinationTarget> {
  readonly record: CopyRecord;
  // How many rows readers saw in its relation when it was read.
  readonly rows: number;
  readonly #destination: Destinations<Target>[Engine];

  constructor(
    destination: Destinations<Target>[Engine],
    { record, rows }: { readonly record: CopyRecord; readonly rows: number },
  ) {
    this.record = record;
    this.rows = rows;
    this.#destination = destination;
    Object.freeze(this);
  }

  // The storage of each stored field, refusing one that files does not hold.
  storages(
    files: readonly FileStorage[],
  ): readonly { readonly field: string; readonly storage: FileStorage }[] {
    return this.record.files.map(({ field, storage: identity }) => {
      const storage = files.find((storage) => storage.identity === identity);
      if (storage === undefined)
        throw new TypeError(
          `Copy of stream ${this.record.stream} stored the files of field ${field} in ${identity}; give that storage to drop them`,
        );
      return { field, storage };
    });
  }

  // Drops its target with the reset of its checkpoints, then the files that no
  // row names any more. The record stays until forget, so what a stop leaves
  // is still listed.
  async drop(
    clock: PipelineClock,
    files: readonly FileStorage[],
  ): Promise<void> {
    const storages = this.storages(files);
    if (!(await dropTarget(this.#destination, this.record, { clock }))) return;
    const { location, writer } = this.record;
    for (const { field, storage } of storages)
      await storage.retain(fileScope({ location, writer, field }), new Set());
  }

  async forget(): Promise<void> {
    await this.#destination.forgetCopy(this.record);
  }
}

// Whether the target was still the copy's. The resets fence a live run of the
// copy. All but the last go before the drop: a stop between them leaves the
// rows and the record, and the same drop again goes on.
async function dropTarget<Target extends DestinationTarget, E extends Engine>(
  destination: Destinations<Target>[E],
  record: CopyRecord,
  { clock }: Pick<Clearing<E>, 'clock'>,
): Promise<boolean> {
  await using checkpoints = await destination.checkpoints({ clock });
  const group = new ConsumerGroup(record.connection, checkpoints.store);
  const copy = named(record.writer, 'copy');
  const streams = new Set<string>();
  for await (const { stream } of group.list())
    if (
      named(stream, 'copy') === copy &&
      named(stream, 'target') === record.location
    )
      streams.add(stream);
  // A full refresh keeps no checkpoint, so its reset only runs the write.
  const [last = record.writer, ...others] = streams;
  for (const stream of others) await group.reset({ stream });
  return await destination.dropCopy(record, {
    clock,
    reset: (write) => group.reset({ stream: last }, { write }),
  });
}

// What a writer (Copy.writer) or the stream of a checkpoint (checkpointStream)
// says under name.
function named(json: string, name: 'copy' | 'target'): unknown {
  return Reflect.get(Object(JSON.parse(json)), name);
}
