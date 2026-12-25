import assert from 'node:assert/strict';
import { hash } from 'node:crypto';
import { open, readFile, rename, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { DuckDB } from '@zukhruf/testing/duckdb';
import {
  ByteWriter,
  ParquetWriter,
  parquetWriteBuffer,
} from 'hyparquet-writer';

import {
  DamagedParquetError,
  EncryptedParquetError,
  NotParquetError,
  UnfinishedParquetError,
  UnsupportedParquetError,
  openParquet,
} from './index.ts';

// A file of two columns, whose one row group is larger than a page.
const orders = () =>
  new Uint8Array(
    parquetWriteBuffer({
      columnData: [
        {
          name: 'id',
          type: 'INT64',
          data: Array.from({ length: 1000 }, (_, id) => BigInt(id)),
        },
        {
          name: 'note',
          type: 'STRING',
          data: Array.from({ length: 1000 }, (_, id) => `note ${id}`),
        },
      ],
    }),
  );

// Breaks when a fact of the footer is dropped, or when a group starts at the
// wrong row.
test('the footer gives the columns, the row groups and the metadata of the writer', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const path = join(scratch.path, 'orders.parquet');
  await database.connection.run(
    `COPY (SELECT CASE WHEN i > 0 THEN i END AS id, i::VARCHAR AS note FROM range(100000) r(i)) TO '${path}' (FORMAT parquet, ROW_GROUP_SIZE 2048, KV_METADATA {origin: 'shop'})`,
  );

  await using file = await openParquet(path);

  assert.equal(file.path, path);
  assert.equal(file.rowCount, 100_000);
  assert.ok(file.rowGroups.length > 40);
  assert.deepEqual(file.keyValueMetadata, [{ key: 'origin', value: 'shop' }]);
  assert.deepEqual(file.columns, [
    {
      name: 'id',
      nullable: true,
      type: {
        kind: 'integer',
        physical: { name: 'INT64' },
        bitWidth: 64,
        signed: true,
      },
    },
    {
      name: 'note',
      nullable: true,
      type: { kind: 'string', physical: { name: 'BYTE_ARRAY' } },
    },
  ]);
  let next = 0;
  for (const [index, group] of file.rowGroups.entries()) {
    const rows = await group.rows();
    assert.equal(group.index, index);
    assert.equal(group.firstRow, next);
    assert.equal(group.rowCount, rows.length);
    assert.deepEqual(
      rows,
      rows.map((_, row) => [
        next + row === 0 ? null : BigInt(next + row),
        String(next + row),
      ]),
    );
    next += rows.length;
  }
  assert.equal(next, 100_000);
});

// Breaks when a repeated key is one, or when a key with no value is undefined or
// an empty text.
test('the metadata of the writer keeps a key that it holds twice and a key with no value', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'orders.parquet');
  await writeFile(
    path,
    new Uint8Array(
      parquetWriteBuffer({
        columnData: [{ name: 'id', type: 'INT32', data: [1] }],
        kvMetadata: [
          { key: 'origin', value: 'shop' },
          { key: 'origin', value: 'web' },
          { key: 'draft' },
          { key: 'note', value: '' },
        ],
      }),
    ),
  );
  await using file = await openParquet(path);

  assert.deepEqual(file.keyValueMetadata, [
    { key: 'origin', value: 'shop' },
    { key: 'origin', value: 'web' },
    { key: 'draft', value: null },
    { key: 'note', value: '' },
  ]);
});

// Breaks when the count is that of the footer, which some writers leave at 0: a
// caller that skips a file of no rows then loses them.
test('the row count is that of the row groups', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'counted.parquet');
  const buffer = new ByteWriter();
  const writer = new ParquetWriter({
    writer: buffer,
    schema: [
      { name: 'root', num_children: 1 },
      { name: 'id', type: 'INT32', repetition_type: 'REQUIRED' },
    ],
  });
  await writer.write({
    columnData: [{ name: 'id', data: [1, 2, 3] }],
    rowGroupSize: 2,
  });
  writer.num_rows = 0n;
  await writer.finish();
  await writeFile(path, buffer.getBytes());
  await using file = await openParquet(path);

  assert.equal(file.rowGroups.length, 2);
  assert.equal(file.rowCount, 3);
});

// Breaks when the open reads a row, which a caller that only declares the
// columns would pay for, or when damage in a row does not name the file.
test('a file whose rows are damaged opens, and the read of a row group says which one', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'orders.parquet');
  const bytes = orders();
  const footer = new DataView(bytes.buffer).getUint32(bytes.length - 8, true);
  bytes.fill(0xff, 4, bytes.length - 8 - footer);
  await writeFile(path, bytes);

  await using file = await openParquet(path);

  assert.equal(file.rowCount, 1000);
  await assert.rejects(
    async () => file.rowGroups[0]?.rows(),
    (error) => {
      assert.ok(error instanceof DamagedParquetError);
      assert.equal(error.path, path);
      assert.equal(error.rowGroup, 0);
      assert.ok(error.message.startsWith(path));
      assert.ok(Error.isError(error.cause));
      return true;
    },
  );
});

// Breaks when the digest is that of other bytes than the footer's: the metadata,
// its length and the magic bytes.
test('the digest of the footer is the SHA-256 of its bytes', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'orders.parquet');
  const bytes = orders();
  const length = new DataView(bytes.buffer).getUint32(bytes.length - 8, true);
  await writeFile(path, bytes);
  await using file = await openParquet(path);

  assert.equal(
    file.footerDigest,
    hash('sha256', bytes.subarray(-(length + 8)), 'base64url'),
  );
});

// Breaks when a read opens the path again: the footer of the old file then
// meets the bytes of the new one.
test('a file that is replaced by a rename while it is open still reads as the old file', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const path = join(scratch.path, 'orders.parquet');
  const next = join(scratch.path, 'next.parquet');
  await database.connection.run(
    `COPY (SELECT i AS id FROM range(5000) r(i)) TO '${path}' (FORMAT parquet, ROW_GROUP_SIZE 2048)`,
  );
  await database.connection.run(
    `COPY (SELECT 'other' AS name FROM range(9)) TO '${next}' (FORMAT parquet)`,
  );
  await using file = await openParquet(path);

  await rename(next, path);

  const groups = await Promise.all(file.rowGroups.map((group) => group.rows()));
  assert.deepEqual(
    groups.flat(),
    Array.from({ length: 5000 }, (_, id) => [BigInt(id)]),
  );
});

// Breaks when the bytes at the two ends of a file are not told apart: a caller
// waits for an unfinished file, and skips one that is not Parquet.
void test.each(
  [
    ['an empty file', () => new Uint8Array(), UnfinishedParquetError],
    [
      'the first byte alone',
      () => orders().subarray(0, 1),
      UnfinishedParquetError,
    ],
    [
      'the first 3 bytes alone',
      () => orders().subarray(0, 3),
      UnfinishedParquetError,
    ],
    [
      'a file of 1 other byte',
      () => new TextEncoder().encode('i'),
      NotParquetError,
    ],
    [
      'a file of 3 other bytes',
      () => new TextEncoder().encode('id\n'),
      NotParquetError,
    ],
    [
      'a file of 4 other bytes',
      () => new TextEncoder().encode('id\n1'),
      NotParquetError,
    ],
    [
      'a text file',
      () => new TextEncoder().encode('id,name\n1,a\n'.repeat(20)),
      NotParquetError,
    ],
    [
      'a file that has lost its start',
      () => orders().subarray(1000),
      NotParquetError,
    ],
    [
      'the first 4 bytes alone',
      () => orders().subarray(0, 4),
      UnfinishedParquetError,
    ],
    [
      'a file that has no footer yet',
      () => orders().subarray(0, 5000),
      UnfinishedParquetError,
    ],
    [
      'a file that lacks its last byte',
      () => orders().subarray(0, -1),
      UnfinishedParquetError,
    ],
    [
      'a file whose last 4 bytes are not those of a footer',
      () => {
        const bytes = orders();
        bytes.set(new TextEncoder().encode('XXXX'), bytes.length - 4);
        return bytes;
      },
      UnfinishedParquetError,
    ],
    [
      'a file whose footer is longer than the file',
      () => {
        const bytes = orders();
        new DataView(bytes.buffer).setUint32(bytes.length - 8, 2 ** 31, true);
        return bytes;
      },
      UnfinishedParquetError,
    ],
    [
      'a file that ends in PARE',
      () => {
        const bytes = orders();
        bytes.set(new TextEncoder().encode('PARE'), bytes.length - 4);
        return bytes;
      },
      EncryptedParquetError,
    ],
  ] as const,
  ([name, bytes, ErrorClass]) =>
    test(`${name} is refused with ${ErrorClass.name}`, async () => {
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
        return true;
      });
    }),
);

// Breaks when the message says of a file what is not so, such as that an empty
// one starts as a Parquet file, or does not say what the user can do.
void test.each(
  [
    [
      'an empty file',
      () => new Uint8Array(),
      'has no whole Parquet footer at its end: it is still being written, or it was cut short',
    ],
    [
      'the first 3 bytes alone',
      () => orders().subarray(0, 3),
      'has no whole Parquet footer at its end: it is still being written, or it was cut short',
    ],
    [
      'a file that lacks its last byte',
      () => orders().subarray(0, -1),
      'has no whole Parquet footer at its end: it is still being written, or it was cut short',
    ],
    [
      'a text file',
      () => new TextEncoder().encode('id,name\n1,a\n'),
      'is not a Parquet file: its first 4 bytes are not PAR1. Select only Parquet files, or remove this one',
    ],
  ] as const,
  ([name, bytes, problem]) =>
    test(`the error of ${name} says what is wrong with it`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'codec-parquet-',
      );
      const path = join(scratch.path, 'refused.parquet');
      await writeFile(path, bytes());

      await assert.rejects(openParquet(path), {
        message: `${path} ${problem}`,
      });
    }),
);

// Breaks when an encrypted footer, which starts in PARE too, is called no
// Parquet file.
test('a file that DuckDB encrypts is refused as encrypted', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const path = join(scratch.path, 'secret.parquet');
  await database.connection.run(
    `PRAGMA add_parquet_key('key', '0123456789012345')`,
  );
  await database.connection.run(
    `COPY (SELECT 1 AS id) TO '${path}' (FORMAT parquet, ENCRYPTION_CONFIG {footer_key: 'key'})`,
  );

  await assert.rejects(openParquet(path), EncryptedParquetError);
});

// Breaks when a row loads without a field that its object cannot hold.
test('a group with a field named __proto__ is refused when it opens', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  await using database = await new DuckDB().database();
  const path = join(scratch.path, 'proto.parquet');
  await database.connection.run(
    `COPY (SELECT [{'__proto__': 1, 'b': 2}] AS items) TO '${path}' (FORMAT parquet)`,
  );

  await assert.rejects(openParquet(path), (error) => {
    assert.ok(error instanceof UnsupportedParquetError);
    assert.match(error.message, /__proto__/);
    return true;
  });
});

test('a group with two fields of one name is refused when it opens', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'twice.parquet');
  await writeFile(
    path,
    new Uint8Array(
      parquetWriteBuffer({
        schema: [
          { name: 'root', num_children: 1 },
          { name: 'size', repetition_type: 'REQUIRED', num_children: 2 },
          { name: 'width', type: 'INT32', repetition_type: 'REQUIRED' },
          { name: 'width', type: 'INT32', repetition_type: 'REQUIRED' },
        ],
        columnData: [{ name: 'size', data: [{ width: 1 }] }],
      }),
    ),
  );

  await assert.rejects(openParquet(path), (error) => {
    assert.ok(error instanceof UnsupportedParquetError);
    assert.match(error.message, /size has two fields named width/);
    return true;
  });
});

// Breaks when the rows of a file that holds only a footer, such as the
// _metadata file of Spark, are looked for in that file.
test('a file whose rows are in another file is refused when it opens', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, '_metadata');
  const buffer = new ByteWriter();
  const writer = new ParquetWriter({
    writer: buffer,
    schema: [
      { name: 'root', num_children: 1 },
      { name: 'id', type: 'INT32', repetition_type: 'REQUIRED' },
    ],
  });
  await writer.write({ columnData: [{ name: 'id', data: [1] }] });
  for (const { columns } of writer.row_groups)
    for (const column of columns) column.file_path = 'part-0.parquet';
  await writer.finish();
  await writeFile(path, buffer.getBytes());

  await assert.rejects(openParquet(path), (error) => {
    assert.ok(error instanceof UnsupportedParquetError);
    assert.match(error.message, /part-0\.parquet/);
    return true;
  });
});

test('a path with no file rejects with the error of the file system', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');

  await assert.rejects(openParquet(join(scratch.path, 'none.parquet')), {
    code: 'ENOENT',
  });
});

// Breaks when hyparquet reads on after the signal, or when the reason comes as
// damage of the file.
void test.each(
  [
    [
      'aborted before the open',
      async (path: string, controller: AbortController) => {
        controller.abort(new Error('stop'));
        await openParquet(path, { signal: controller.signal });
      },
    ],
    [
      'given to the open and aborted after it',
      async (path: string, controller: AbortController) => {
        await using file = await openParquet(path, {
          signal: controller.signal,
        });
        controller.abort(new Error('stop'));
        await file.rowGroups[0]?.rows();
      },
    ],
    [
      'given to a read and aborted when every fetch has started',
      async (path: string, controller: AbortController) => {
        await using file = await openParquet(path);
        const rows = file.rowGroups[0]?.rows({ signal: controller.signal });
        // Every fetch starts in these turns, and none can end in them: the
        // bytes of a file come with the event loop, which does not run.
        for (let turn = 0; turn < 100; turn++) await Promise.resolve();
        controller.abort(new Error('stop'));
        await rows;
      },
    ],
  ] as const,
  ([name, read]) =>
    test(`a signal ${name} stops the read with its reason`, async () => {
      await using scratch = await new TemporaryFiles().directory(
        'codec-parquet-',
      );
      const path = join(scratch.path, 'orders.parquet');
      await writeFile(path, orders());

      await assert.rejects(read(path, new AbortController()), {
        message: 'stop',
      });
    }),
);

// Breaks when the signal of one read stops the reads after it.
test('a file reads on after one of its reads is stopped', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'orders.parquet');
  await writeFile(path, orders());
  await using file = await openParquet(path);
  await assert.rejects(
    async () => file.rowGroups[0]?.rows({ signal: AbortSignal.abort() }),
    { name: 'AbortError' },
  );

  assert.equal((await file.rowGroups[0]?.rows())?.length, 1000);
});

// Breaks when an error of the file system is called damage of the file.
test('a read of a file that is disposed rejects with the error of the file system', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'orders.parquet');
  await writeFile(path, orders());
  const file = await openParquet(path);
  await file[Symbol.asyncDispose]();

  await assert.rejects(async () => file.rowGroups[0]?.rows(), {
    code: 'EBADF',
  });
});

// Breaks when the bytes that a file has lost since it opened read as zeros.
test('a file that is cut short while it is open is an error', async () => {
  await using scratch = await new TemporaryFiles().directory('codec-parquet-');
  const path = join(scratch.path, 'orders.parquet');
  await writeFile(path, orders());
  await using file = await openParquet(path);
  await using writable = await open(path, 'r+');
  await writable.truncate(100);

  await assert.rejects(
    async () => file.rowGroups[0]?.rows(),
    (error) => {
      assert.ok(error instanceof DamagedParquetError);
      assert.ok(Error.isError(error.cause));
      assert.match(
        error.cause.message,
        /orders\.parquet gave 96 of the \d+ bytes at 4$/,
      );
      return true;
    },
  );
  assert.equal((await readFile(path)).length, 100);
});
