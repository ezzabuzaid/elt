import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { text } from 'node:stream/consumers';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { DuckDB } from '@zukhruf/testing/duckdb';
import { ByteWriter, parquetWriteBuffer } from 'hyparquet-writer';
// No public API of the two packages changes the codec that a footer names, or
// writes a dictionary of no values.
import { serializeTCompactProtocol } from 'hyparquet-writer/src/thrift.js';
import { deserializeTCompactProtocol } from 'hyparquet/src/thrift.js';

import {
  DamagedParquetError,
  type ParquetRow,
  UnsupportedParquetError,
  openParquet,
} from './index.ts';

// Breaks when a codec has no decompressor, or one that gives other bytes.
void test.each(
  ['uncompressed', 'snappy', 'gzip', 'zstd', 'brotli', 'lz4_raw'] as const,
  (codec) =>
    test(`each row of a file of DuckDB in ${codec} is the one that DuckDB reads`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'codec-parquet-',
      );
      await using database = await new DuckDB().database();
      const path = join(scratch.path, 'orders.parquet');
      await database.connection.run(
        `COPY (SELECT i AS id, 'note ' || hash(i) || repeat('x', (i % 40)::INTEGER) AS note, CASE WHEN i % 7 != 0 THEN [i, NULL] END AS parts FROM range(5000) r(i)) TO '${path}' (FORMAT parquet, COMPRESSION ${codec}, ROW_GROUP_SIZE 2048)`,
      );
      const oracle = await database.connection.runAndReadAll(
        `SELECT id, note, parts[1] FROM read_parquet('${path}')`,
      );
      await using file = await openParquet(path);
      const rows: ParquetRow[] = [];

      for (const group of file.rowGroups) rows.push(...(await group.rows()));

      assert.deepEqual(
        rows,
        oracle
          .getRows()
          .map(([id, note, part]) => [
            id,
            note,
            part === null ? null : [part, null],
          ]),
      );
    }),
);

// The LZ4 block format, with every byte a literal and none a match.
function lz4Block(bytes: Uint8Array): Uint8Array {
  const more = bytes.length - 15;
  return Uint8Array.of(
    0xf0,
    ...new Uint8Array(Math.floor(more / 255)).fill(255),
    more % 255,
    ...bytes,
  );
}

function bigEndian(length: number): Uint8Array {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setUint32(0, length);
  return bytes;
}

// Hadoop puts the length of the bytes before the blocks that hold them, and the
// length of each block before the block.
function hadoopFrame(length: number, ...blocks: Uint8Array[]): Uint8Array {
  return Buffer.concat([
    bigEndian(length),
    ...blocks.flatMap((block) => [bigEndian(block.length), block]),
  ]);
}

// One frame of three blocks, as Hadoop writes bytes that its buffer cannot hold.
function threeBlocks(
  bytes: Uint8Array,
  lastBlock: (bytes: Uint8Array) => Uint8Array,
): Uint8Array {
  return hadoopFrame(
    bytes.length,
    lz4Block(bytes.subarray(0, 700)),
    lz4Block(bytes.subarray(700, 1400)),
    lastBlock(bytes.subarray(1400)),
  );
}

const notes = Array.from({ length: 200 }, (_, row) => `note ${row}`);

const notesIn = (
  codec: 'GZIP' | 'LZ4' | 'LZ4_RAW',
  compress: (bytes: Uint8Array) => Uint8Array,
) =>
  new Uint8Array(
    parquetWriteBuffer({
      columnData: [{ name: 'note', type: 'STRING', data: notes }],
      codec,
      compressors: { [codec]: compress },
    }),
  );

// Breaks when LZ4 is read as LZ4_RAW, or when only some of its forms are.
void test.each(
  [
    [
      'two frames of Hadoop',
      (bytes: Uint8Array) =>
        Buffer.concat([
          hadoopFrame(500, lz4Block(bytes.subarray(0, 500))),
          hadoopFrame(bytes.length - 500, lz4Block(bytes.subarray(500))),
        ]),
    ],
    [
      'one frame of three blocks',
      (bytes: Uint8Array) => threeBlocks(bytes, lz4Block),
    ],
    ['one block with no frame', lz4Block],
  ] as const,
  ([name, compress]) =>
    test(`a page in LZ4 as ${name} gives its rows`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'codec-parquet-',
      );
      const path = join(scratch.path, 'notes.parquet');
      await writeFile(path, notesIn('LZ4', compress));
      await using file = await openParquet(path);

      assert.deepEqual(
        await file.rowGroups[0]?.rows(),
        notes.map((note) => [note]),
      );
    }),
);

// The same file, whose footer says LZ4 for the codec of each column chunk.
function namedLz4(bytes: Uint8Array): Uint8Array {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const start = bytes.length - 8 - view.getUint32(bytes.length - 8, true);
  // FileMetaData, with each field under its id: row_groups, the columns of each,
  // their meta_data, and its codec.
  const metadata: {
    field_4?: { field_1: { field_3: { field_4: number } }[] }[];
  } = deserializeTCompactProtocol({ view, offset: start });
  for (const { field_1: columns } of metadata.field_4 ?? [])
    for (const { field_3: column } of columns) column.field_4 = 5;
  const writer = new ByteWriter();
  writer.appendBytes(bytes.subarray(0, start));
  serializeTCompactProtocol(writer, metadata);
  writer.appendUint32(writer.offset - start);
  writer.appendBytes(new TextEncoder().encode('PAR1'));
  return writer.getBytes();
}

// Breaks when a block is taken for frames by its first bytes. DuckDB does not
// read LZ4, so its rows are those of the file before the codec is renamed.
test('a page in LZ4 as one block that starts as a frame of a length below 0 gives its rows', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const path = join(scratch.path, 'notes.parquet');
  await database.connection.run(
    `COPY (SELECT 'note ' || md5(i::VARCHAR) AS note FROM range(3000) r(i)) TO '${path}' (FORMAT parquet, COMPRESSION lz4_raw, DICTIONARY_SIZE_LIMIT 1)`,
  );
  const oracle = await database.connection.runAndReadAll(
    `SELECT note FROM read_parquet('${path}')`,
  );
  const bytes = await readFile(path);
  assert.ok(
    bytes.includes(Uint8Array.fromHex('f62103000000f02e')),
    'the block starts with other bytes',
  );
  await writeFile(path, namedLz4(bytes));
  await using file = await openParquet(path);

  assert.deepEqual(await file.rowGroups[0]?.rows(), oracle.getRows());
});

// Breaks when the bytes that a block lacks read as zeros, or when those that it
// has past the page are dropped.
void test.each(
  [
    ['LZ4_RAW', 'is short', (bytes: Uint8Array) => lz4Block(bytes.subarray(1))],
    [
      'LZ4_RAW',
      'is long',
      // A match of 4 bytes, each the one before it.
      (bytes: Uint8Array) =>
        Buffer.concat([lz4Block(bytes), Uint8Array.of(1, 0)]),
    ],
    [
      'LZ4_RAW',
      'ends inside its literals',
      (bytes: Uint8Array) => lz4Block(bytes).subarray(0, -1),
    ],
    ['LZ4', 'is short', (bytes: Uint8Array) => lz4Block(bytes.subarray(1))],
    [
      'LZ4',
      'is short in a frame of Hadoop',
      (bytes: Uint8Array) =>
        hadoopFrame(bytes.length - 1, lz4Block(bytes.subarray(1))),
    ],
    [
      'LZ4',
      'is short, the last of three in a frame of Hadoop',
      (bytes: Uint8Array) =>
        threeBlocks(bytes, (last) => lz4Block(last.subarray(1))),
    ],
    [
      'LZ4',
      'ends inside its literals, the last of three in a frame of Hadoop',
      (bytes: Uint8Array) =>
        threeBlocks(bytes, (last) => lz4Block(last).subarray(0, -1)),
    ],
  ] as const,
  ([codec, name, compress]) =>
    test(`a page in ${codec} whose block ${name} is damage`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'codec-parquet-',
      );
      const path = join(scratch.path, 'notes.parquet');
      await writeFile(path, notesIn(codec, compress));
      await using file = await openParquet(path);

      await assert.rejects(
        async () => file.rowGroups[0]?.rows(),
        (error) => {
          assert.ok(error instanceof DamagedParquetError);
          assert.ok(Error.isError(error.cause));
          assert.match(error.cause.message, /^the LZ4 page holds/);
          return true;
        },
      );
    }),
);

// A column of three nulls in LZ4, whose dictionary has no values and is these
// bytes. The structs have each field under its id, as in namedLz4.
function nullsWithDictionary(dictionary: Uint8Array): Uint8Array {
  const utf8 = (value: string) => new TextEncoder().encode(value);
  const writer = new ByteWriter();
  writer.appendBytes(utf8('PAR1'));
  const dictionaryStart = writer.offset;
  serializeTCompactProtocol(writer, {
    field_1: 2, // DICTIONARY_PAGE
    field_2: 0,
    field_3: dictionary.length,
    field_7: { field_1: 0, field_2: 0 },
  });
  writer.appendBytes(dictionary);
  const dataStart = writer.offset;
  // Two bytes of levels after their length: a run of three, each 0. Then the
  // width of an index.
  const levels = Uint8Array.of(2, 0, 0, 0, 3 << 1, 0, 0);
  const page = hadoopFrame(
    levels.length,
    Uint8Array.of(levels.length << 4, ...levels),
  );
  serializeTCompactProtocol(writer, {
    field_1: 0, // DATA_PAGE
    field_2: levels.length,
    field_3: page.length,
    field_5: { field_1: 3, field_2: 8, field_3: 3, field_4: 3 },
  });
  writer.appendBytes(page);
  const end = writer.offset;
  const size = BigInt(end - dictionaryStart);
  serializeTCompactProtocol(writer, {
    field_1: 1,
    field_2: [
      { field_4: utf8('root'), field_5: 1 },
      { field_1: 1, field_3: 1, field_4: utf8('id') }, // An optional INT32
    ],
    field_3: 3n,
    field_4: [
      {
        field_1: [
          {
            field_2: 0n,
            field_3: {
              field_1: 1, // INT32
              field_2: [0, 3, 8], // PLAIN, RLE and RLE_DICTIONARY
              field_3: [utf8('id')],
              field_4: 5, // LZ4
              field_5: 3n,
              field_6: size,
              field_7: size,
              field_9: BigInt(dataStart),
              field_11: BigInt(dictionaryStart),
            },
          },
        ],
        field_2: size,
        field_3: 3n,
      },
    ],
  });
  writer.appendUint32(writer.offset - end);
  writer.appendBytes(utf8('PAR1'));
  return writer.getBytes();
}

// Breaks when a frame must have a block. Hadoop's stream writes no bytes as the
// length 0 alone, and Arrow as a frame of one block that gives none.
void test.each(
  [
    ['Hadoop', hadoopFrame(0)],
    ['Arrow', hadoopFrame(0, Uint8Array.of(0))],
  ] as const,
  ([name, dictionary]) =>
    test(`an empty dictionary page in LZ4 as ${name} writes it gives the nulls after it`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'codec-parquet-',
      );
      const path = join(scratch.path, 'nulls.parquet');
      await writeFile(path, nullsWithDictionary(dictionary));
      await using file = await openParquet(path);

      assert.deepEqual(await file.rowGroups[0]?.rows(), [
        [null],
        [null],
        [null],
      ]);
    }),
);

// Breaks when the memory for a page grows with the frames in it that give no
// bytes: the process then ends, and no caller can catch that. The cap on the heap
// makes 20 MB of zeros, which are 2.5 million such frames, enough to end it.
test('a page in LZ4 of zeros is damage, in a heap that is smaller than an object for each of its frames', async (t) => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'zeros.parquet');
  await writeFile(
    path,
    notesIn('LZ4', () => new Uint8Array(20_000_000)),
  );

  const reading = spawn(
    process.execPath,
    [
      '--max-old-space-size=64',
      '--input-type=module',
      '-e',
      `const { DamagedParquetError, openParquet } = await import(process.env.CODEC);
      await using file = await openParquet(process.env.FILE);
      try {
        await file.rowGroups[0].rows();
      } catch (error) {
        console.log(error instanceof DamagedParquetError ? 'damage' : error);
      }`,
    ],
    {
      env: {
        ...process.env,
        CODEC: import.meta.resolve('./index.ts'),
        FILE: path,
      },
      signal: t.signal,
      stdio: ['ignore', 'pipe', 'inherit'],
    },
  );
  const [output] = await Promise.all([
    text(reading.stdout),
    once(reading, 'close'),
  ]);

  assert.equal(output, 'damage\n');
});

// Breaks when an error of node:zlib, which has a code, is taken for one of the
// file system.
test('a page in GZIP whose bytes are not GZIP is damage', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'notes.parquet');
  await writeFile(
    path,
    notesIn('GZIP', (bytes) => bytes),
  );
  await using file = await openParquet(path);

  await assert.rejects(
    async () => file.rowGroups[0]?.rows(),
    DamagedParquetError,
  );
});

// Breaks when the codec is met in the first row, after the caller has declared
// the columns.
test('a file in LZO is refused when it opens', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'lzo.parquet');
  await writeFile(
    path,
    new Uint8Array(
      parquetWriteBuffer({
        columnData: [{ name: 'id', type: 'INT32', data: [1] }],
        codec: 'LZO',
        // Only the name of the codec is read, so the bytes need not be LZO.
        compressors: { LZO: (bytes) => bytes },
      }),
    ),
  );

  await assert.rejects(openParquet(path), (error) => {
    assert.ok(error instanceof UnsupportedParquetError);
    assert.equal(error.path, path);
    assert.match(error.message, /column id is compressed with LZO/);
    return true;
  });
});
