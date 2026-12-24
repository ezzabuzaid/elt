import assert from 'node:assert/strict';
import { open, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setImmediate } from 'node:timers/promises';
import { inspect } from 'node:util';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { DuckDB } from '@zukhruf/testing/duckdb';
import { ByteWriter, parquetWriteBuffer } from 'hyparquet-writer';
// No public API of the two packages writes the encryption of a column, an
// annotation of a newer version of the format, or a footer that lacks a field.
import { serializeTCompactProtocol } from 'hyparquet-writer/src/thrift.js';
import { deserializeTCompactProtocol } from 'hyparquet/src/thrift.js';

import {
  DamagedParquetError,
  EncryptedParquetError,
  NotParquetError,
  ParquetValueError,
  UnfinishedParquetError,
  UnsupportedParquetError,
  openParquet,
} from './index.ts';

// Two columns of three rows, in one row group, with no statistics: hyparquet
// reads those of a column by the type of another one when it does not know a
// type.
const orders = ({ nullable = true } = {}) =>
  new Uint8Array(
    parquetWriteBuffer({
      statistics: false,
      columnData: [
        { name: 'id', type: 'INT64', data: [1n, 2n, 3n], nullable },
        { name: 'note', type: 'STRING', data: ['a', 'b', 'c'] },
      ],
    }),
  );

const metadataStart = (bytes: Uint8Array) =>
  bytes.length -
  8 -
  new DataView(bytes.buffer).getUint32(bytes.length - 8, true);

// Structs of the footer, with each field under its id in
// https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift
interface Structs {
  // SchemaElement of the column id
  readonly element: object;
  // RowGroup
  readonly group: { field_1: object[] };
  // ColumnChunk of the column id
  readonly chunk: object;
  // ColumnMetaData of that chunk
  readonly column: object;
}

// Gives a struct these fields. The fields of a struct are in the order of their
// ids.
function set(struct: object, fields: object): void {
  const id = ([field]: [string, unknown]) =>
    Number(field.slice('field_'.length));
  const sorted = Object.entries({ ...struct, ...fields }).toSorted(
    (a, b) => id(a) - id(b),
  );
  for (const field of Object.keys(struct))
    Reflect.deleteProperty(struct, field);
  Object.assign(struct, Object.fromEntries(sorted));
}

// The file, with a footer that is not as it was written.
function withFooter(
  edit: (structs: Structs) => void,
  bytes = orders(),
): Uint8Array {
  const start = metadataStart(bytes);
  const file: {
    field_2?: object[];
    field_4?: { field_1: { field_3?: object }[] }[];
  } = deserializeTCompactProtocol({
    view: new DataView(bytes.buffer),
    offset: start,
  });
  const element = file.field_2?.[1];
  const group = file.field_4?.[0];
  const chunk = group?.field_1[0];
  const column = chunk?.field_3;
  assert.ok(element);
  assert.ok(group);
  assert.ok(chunk);
  assert.ok(column);
  edit({ element, group, chunk, column });
  const writer = new ByteWriter();
  writer.appendBytes(bytes.subarray(0, start));
  serializeTCompactProtocol(writer, file);
  writer.appendUint32(writer.offset - start);
  writer.appendBytes(new TextEncoder().encode('PAR1'));
  return writer.getBytes();
}

// Breaks when a footer that lacks a field, or points out of the file, opens: the
// first read of a row then fails with an error of no type, or ends the process.
void test.each(
  [
    [
      'whose metadata has no field',
      () =>
        Uint8Array.of(
          ...new TextEncoder().encode('PAR1'),
          0,
          0,
          0,
          0,
          ...new TextEncoder().encode('PAR1'),
        ),
      DamagedParquetError,
      null,
      /its footer does not decode/,
    ],
    [
      'with fewer column chunks than columns',
      () =>
        withFooter(({ group }) => {
          group.field_1.pop();
        }),
      DamagedParquetError,
      0,
      /1 column chunks for 2 columns/,
    ],
    [
      'with a row group of no row count',
      () => withFooter(({ group }) => set(group, { field_3: undefined })),
      DamagedParquetError,
      0,
      /no row count/,
    ],
    [
      'with a row group of fewer than 0 rows',
      () => withFooter(({ group }) => set(group, { field_3: -1n })),
      DamagedParquetError,
      0,
      /no row count/,
    ],
    [
      'with a column chunk of no offset',
      () => withFooter(({ column }) => set(column, { field_9: undefined })),
      DamagedParquetError,
      0,
      /column chunk 0 is not in the bytes before the footer/,
    ],
    [
      'with a column chunk of no offset and no size',
      () =>
        withFooter(({ column }) =>
          set(column, { field_7: undefined, field_9: undefined }),
        ),
      DamagedParquetError,
      0,
      /column chunk 0 is not in the bytes before the footer/,
    ],
    [
      'with a column chunk of no size',
      () => withFooter(({ column }) => set(column, { field_7: undefined })),
      DamagedParquetError,
      0,
      /column chunk 0 is not in the bytes before the footer/,
    ],
    [
      'with a column chunk of a size below 0',
      () => withFooter(({ column }) => set(column, { field_7: -1n })),
      DamagedParquetError,
      0,
      /column chunk 0 is not in the bytes before the footer/,
    ],
    [
      'with a column chunk that ends in the footer',
      () =>
        withFooter(({ column }) =>
          set(column, {
            field_7: BigInt(metadataStart(orders()) - 3),
          }),
        ),
      DamagedParquetError,
      0,
      /column chunk 0 is not in the bytes before the footer/,
    ],
    [
      'with a column chunk of an offset below 0',
      () => withFooter(({ column }) => set(column, { field_9: -1n })),
      DamagedParquetError,
      0,
      /column chunk 0 is not in the bytes before the footer/,
    ],
    [
      // The chunk starts at its dictionary, so its size alone does not take it
      // into the footer.
      'with a data page past the start of the footer',
      () =>
        withFooter(({ column }) =>
          set(column, {
            field_9: BigInt(metadataStart(orders()) + 1),
            field_11: 4n,
          }),
        ),
      DamagedParquetError,
      0,
      /column chunk 0 is not in the bytes before the footer/,
    ],
    [
      'with a dictionary past the end of the file',
      () => withFooter(({ column }) => set(column, { field_11: 2n ** 40n })),
      DamagedParquetError,
      0,
      /column chunk 0 is not in the bytes before the footer/,
    ],
    [
      // One flipped bit of the count. hyparquet builds a row for each.
      'with a row group of more rows than its columns have values',
      () => withFooter(({ group }) => set(group, { field_3: 2n ** 28n + 3n })),
      DamagedParquetError,
      0,
      /column chunk 0 does not count a value for each of the 268435459 rows/,
    ],
    [
      'with a column chunk of no value count',
      () => withFooter(({ column }) => set(column, { field_5: undefined })),
      DamagedParquetError,
      0,
      /column chunk 0 does not count a value for each of the 3 rows/,
    ],
    [
      'with a column chunk of a value count below 0',
      () => withFooter(({ column }) => set(column, { field_5: -1n })),
      DamagedParquetError,
      0,
      /column chunk 0 does not count a value for each of the 3 rows/,
    ],
    [
      'with a FIXED_LEN_BYTE_ARRAY of no length',
      () => withFooter(({ element }) => set(element, { field_1: 7 })),
      DamagedParquetError,
      null,
      /id is a FIXED_LEN_BYTE_ARRAY of no length/,
    ],
    [
      'with a physical type that no version has',
      () => withFooter(({ element }) => set(element, { field_1: 99 })),
      UnsupportedParquetError,
      undefined,
      /id has no physical type/,
    ],
    [
      // ColumnMetaData.encodings, with an id that no version has.
      'with a column chunk in an encoding of a newer version',
      () => withFooter(({ column }) => set(column, { field_2: [3, 30] })),
      UnsupportedParquetError,
      undefined,
      /column id is in an encoding that hyparquet does not decode/,
    ],
    [
      // The ids of BIT_PACKED and PLAIN. The levels of a column of optional
      // values are then in BIT_PACKED, which hyparquet reads as RLE.
      'with optional values and no encoding for their levels but the old one',
      () => withFooter(({ column }) => set(column, { field_2: [4, 0] })),
      UnsupportedParquetError,
      undefined,
      /column id can have its levels in BIT_PACKED/,
    ],
    [
      // RLE can be the encoding of the one kind of level, and BIT_PACKED that of
      // the other.
      'with repeated values that lists the old encoding of levels',
      () =>
        withFooter(({ element, column }) => {
          set(element, { field_3: 2 });
          set(column, { field_2: [4, 3, 0] });
        }),
      UnsupportedParquetError,
      undefined,
      /column id can have its levels in BIT_PACKED/,
    ],
    [
      // TimestampType, whose unit has a field that no version has.
      'with a timestamp in a unit of a newer version',
      () =>
        withFooter(({ element }) =>
          set(element, {
            field_10: { field_8: { field_1: true, field_2: { field_4: {} } } },
          }),
        ),
      UnsupportedParquetError,
      undefined,
      /a time in a unit that hyparquet does not know/,
    ],
    [
      'with a timestamp of no unit',
      () =>
        withFooter(({ element }) =>
          set(element, {
            field_10: { field_8: { field_1: true, field_2: {} } },
          }),
        ),
      DamagedParquetError,
      null,
      /its footer does not decode/,
    ],
    [
      'with a timestamp whose unit is a string',
      () =>
        withFooter(({ element }) =>
          set(element, {
            field_10: {
              field_8: {
                field_1: true,
                field_2: new TextEncoder().encode('ab'),
              },
            },
          }),
        ),
      DamagedParquetError,
      null,
      /its footer does not decode/,
    ],
    [
      'with a timestamp whose unit is a list',
      () =>
        withFooter(({ element }) =>
          set(element, {
            field_10: { field_8: { field_1: true, field_2: [5] } },
          }),
        ),
      DamagedParquetError,
      null,
      /its footer does not decode/,
    ],
    [
      'with a timestamp in a unit of a newer version that is no struct',
      () =>
        withFooter(({ element }) =>
          set(element, {
            field_10: { field_8: { field_1: true, field_2: { field_4: 5 } } },
          }),
        ),
      DamagedParquetError,
      null,
      /its footer does not decode/,
    ],
    [
      'with a column chunk of no metadata',
      () => withFooter(({ chunk }) => set(chunk, { field_3: undefined })),
      UnsupportedParquetError,
      undefined,
      /column chunk 0 of row group 0 has no metadata/,
    ],
    [
      // ColumnChunk.crypto_metadata, with ENCRYPTION_WITH_FOOTER_KEY.
      'with an encrypted column',
      () => withFooter(({ chunk }) => set(chunk, { field_8: { field_1: {} } })),
      EncryptedParquetError,
      undefined,
      /column id is encrypted/,
    ],
  ] as const,
  ([name, bytes, ErrorClass, rowGroup, message]) =>
    test(`a file ${name} is refused when it opens`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'codec-parquet-',
      );
      const path = join(scratch.path, 'refused.parquet');
      await writeFile(path, bytes());

      await assert.rejects(openParquet(path), (error) => {
        assert.ok(error instanceof ErrorClass);
        assert.equal(error.name, ErrorClass.name);
        assert.equal(error.path, path);
        assert.ok(error.message.startsWith(path));
        assert.match(error.message, message);
        assert.equal(
          error instanceof DamagedParquetError ? error.rowGroup : undefined,
          rowGroup,
        );
        return true;
      });
    }),
);

// Breaks when a chunk is refused for the offset 0 that some writers give a
// column with no dictionary.
test('a dictionary at the offset 0 is no dictionary', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'zero.parquet');
  await writeFile(
    path,
    withFooter(({ column }) => set(column, { field_11: 0n })),
  );
  await using file = await openParquet(path);

  assert.deepEqual(await file.rowGroups[0]?.rows(), [
    [1n, 'a'],
    [2n, 'b'],
    [3n, 'c'],
  ]);
});

// Breaks when a chunk is refused for BIT_PACKED, whose id is 4, although no
// level is in it: old writers list it for the levels that a column does not have.
void test.each(
  [
    ['optional values, beside RLE', true, [4, 3, 0]],
    ['required values, without RLE', false, [4, 0]],
  ] as const,
  ([name, nullable, encodings]) =>
    test(`a column chunk that lists the old encoding of levels for ${name} gives its rows`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'codec-parquet-',
      );
      const path = join(scratch.path, 'levels.parquet');
      await writeFile(
        path,
        withFooter(
          ({ column }) => set(column, { field_2: [...encodings] }),
          orders({ nullable }),
        ),
      );
      await using file = await openParquet(path);

      assert.deepEqual(await file.rowGroups[0]?.rows(), [
        [1n, 'a'],
        [2n, 'b'],
        [3n, 'c'],
      ]);
    }),
);

// Breaks when the id of the annotation is lost, or is a name of hyparquet.
test('an annotation of a newer version of the format is the id of its field', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'newer.parquet');
  await writeFile(
    path,
    withFooter(({ element }) =>
      // LogicalType, with a field that no version has.
      set(element, { field_10: { field_2555: {} } }),
    ),
  );
  await using file = await openParquet(path);

  assert.deepEqual(file.columns[0]?.type, {
    kind: 'unknown',
    annotation: 2555,
    type: {
      kind: 'integer',
      physical: { name: 'INT64' },
      bitWidth: 64,
      signed: true,
    },
  });
  assert.equal((await file.rowGroups[0]?.rows())?.length, 3);
});

// The error that a caller catches when it reads the whole file, if any.
async function readForError(path: string): Promise<unknown> {
  try {
    await using file = await openParquet(path);
    const names = [
      ...file.columns.map(({ name }) => name),
      ...file.keyValueMetadata.map(({ key }) => key),
    ];
    if (names.some((name) => typeof name !== 'string'))
      return new TypeError('a name that is no string');
    for (const group of file.rowGroups) await group.rows();
    return undefined;
  } catch (error) {
    return error;
  }
}

// Breaks when damage ends the process, past the caller that catches every error,
// or gives an error that does not name the file. It flips each bit of the
// metadata and of its length, and reads every row. The file is one of DuckDB,
// where some flips take both the offset and the size of a column chunk away:
// hyparquet then reads at NaN in a promise that it does not await.
test('a footer with any one bit flipped is read, or is refused with an error of this package', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const path = join(scratch.path, 'orders.parquet');
  await database.connection.run(
    `COPY (SELECT i AS id, 'note ' || i AS note FROM range(3) r(i)) TO '${path}' (FORMAT parquet, KV_METADATA {origin: 'shop'})`,
  );
  const bytes = new Uint8Array(await readFile(path));
  await using handle = await open(path, 'r+');
  const errors = [
    DamagedParquetError,
    EncryptedParquetError,
    NotParquetError,
    ParquetValueError,
    UnfinishedParquetError,
    UnsupportedParquetError,
  ];
  const unhandled: unknown[] = [];
  const listener = (reason: unknown) => {
    unhandled.push(reason);
  };
  process.on('unhandledRejection', listener);
  try {
    for (let at = metadataStart(bytes); at < bytes.length - 4; at++)
      for (let bit = 0; bit < 8; bit++) {
        const flipped = (bytes[at] ?? 0) ^ (1 << bit);
        await handle.write(Uint8Array.of(flipped), 0, 1, at);
        const error = await readForError(path);
        if (error !== undefined)
          assert.ok(
            errors.some((ErrorClass) => error instanceof ErrorClass),
            `bit ${bit} of byte ${at} gives ${inspect(error)}`,
          );
        // Node reports a rejection that nothing awaits before the next turn of
        // the event loop.
        await setImmediate();
        assert.deepEqual(unhandled, [], `bit ${bit} of byte ${at}`);
        await handle.write(bytes, at, 1, at);
      }
  } finally {
    process.off('unhandledRejection', listener);
  }
});
