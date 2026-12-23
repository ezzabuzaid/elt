import type { BigIntStats } from 'node:fs';

import { type SchemaRecord, Stream, validateRecords } from '@eltjs/elt';

const time = { type: 'string', format: 'date-time', precision: 9 } as const;

const name = 'files';
const jsonSchema = {
  type: 'object',
  description:
    'The files in folders on this machine: one row for each file, as the last pass found it.',
  properties: {
    directory: {
      type: 'string',
      description:
        'The absolute path of the folder that the user chose, which holds the file at any depth.',
    },
    path: {
      type: 'string',
      description:
        'The path of the file in directory, with / between the names. A file that moves gets a new row.',
    },
    size: {
      type: 'integer',
      description: 'The size of the file in bytes.',
    },
    mtime: {
      ...time,
      description:
        'When the content of the file was last written, in UTC. A program can set it back, for example when it unpacks an archive.',
    },
    ctime: {
      ...time,
      description:
        'When the file or its record last changed, in UTC: a write, a rename or a new permission. The system sets it. It is not the creation time.',
    },
    availableLocally: {
      type: 'boolean',
      description:
        'Whether the content of the file is on this machine. False for an iCloud file that macOS has not downloaded, which has a row and no text or stored file.',
    },
    readable: {
      type: 'boolean',
      description:
        'Whether this process may read the file. False for a file that the system refuses to it, which has a row and no text or stored file until the process gets access.',
    },
  },
  required: [
    'directory',
    'path',
    'size',
    'mtime',
    'ctime',
    'availableLocally',
    'readable',
  ],
} as const;

export type FileRecord = SchemaRecord<typeof jsonSchema.properties>;

export const filesStream = new Stream({
  name,
  jsonSchema,
  primaryKey: ['directory', 'path'],
  partitionKey: ['directory'],
  supportedSyncModes: ['full_refresh', 'incremental'],
  sourceDefinedCursor: true,
  emitsDeletes: true,
  supportsFileTransfer: true,
});

export type ListedFile = {
  readonly path: string;
  readonly stat: BigIntStats;
  readonly availableLocally: boolean;
  readonly readable: boolean;
};

export function fileRecords(
  directory: string,
  files: readonly ListedFile[],
): FileRecord[] {
  return validateRecords(
    { name, jsonSchema },
    files.map(({ path, stat, availableLocally, readable }) => ({
      directory,
      path,
      size: Number(stat.size),
      mtime: timestamp(stat.mtimeNs),
      ctime: timestamp(stat.ctimeNs),
      availableLocally,
      readable,
    })),
    'The file system',
  );
}

// The date-time format has the years 0000 to 9999.
const { epochNanoseconds: firstTime } = Temporal.Instant.from(
  '0000-01-01T00:00:00Z',
);
const { epochNanoseconds: lastTime } = Temporal.Instant.from(
  '9999-12-31T23:59:59.999999999Z',
);

// Whether a row can hold the times of a file. A file system can keep a time
// that the date-time format cannot write.
export function hasDateTimes({ mtimeNs, ctimeNs }: BigIntStats): boolean {
  return [mtimeNs, ctimeNs].every(
    (nanoseconds) => nanoseconds >= firstTime && nanoseconds <= lastTime,
  );
}

const nanosecondsPerSecond = 1_000_000_000n;

// A Date holds milliseconds, so the fraction is written beside it. It counts
// up from the second before, also for a time before 1970.
function timestamp(nanoseconds: bigint): string {
  const fraction =
    ((nanoseconds % nanosecondsPerSecond) + nanosecondsPerSecond) %
    nanosecondsPerSecond;
  const second = new Date(Number((nanoseconds - fraction) / 1_000_000n));
  return second
    .toISOString()
    .replace('.000Z', `.${String(fraction).padStart(9, '0')}Z`);
}
