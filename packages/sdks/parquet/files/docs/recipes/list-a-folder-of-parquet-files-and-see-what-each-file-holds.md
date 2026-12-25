# Recipe: List a folder of Parquet files and see what each file holds

**Use case.** Another program exports its orders as many Parquet files, in one folder for each month. You want to know which files are there, which month each file has, how to tell later that a file changed, and which columns the files have together. The month is only in the folder names, so a program that reads only the files does not find it. The files can also differ: a newer file can have a column that an older file does not have, or a wider type for the same column.

**What you need.** `@eltjs/sdk-parquet-files`, the absolute path of the folder, and one or more globs. The program below also uses `hyparquet-writer`, but only to make the example files. You do not need it to read your own folder.

## The steps

1. Make a `ParquetFolder`. Give it the absolute path in `root`, and the globs in `globs`. Write each glob from the root down, such as `orders/**/*.parquet`.
2. Call `list()`. It gives a listing with the files in `files`, and the partition keys in `partitionKeys`.
3. Read `path` and `partition` of each file. The listing opened no file for them.
4. Open a file with `await using opened = await file.open()`. Read its fingerprint in `opened.fingerprint`, and its number of rows in `opened.parquet.rowCount`.
5. Call `columns()` of the listing. It gives the merged columns in `merged`, and each partition key that is also a merged column in `clashes`.

## The program

The program makes a folder with two Parquet files and one file `_SUCCESS`, which is not Parquet. It prints the partition values, the rows and the fingerprint of each Parquet file, and then the merged columns. At the end it shows the error for a glob that starts with `./`.

```ts title="list-parquet-folder.ts"
import { mkdir, mkdtemp, rm, utimes, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';

import { type ColumnSource, parquetWriteBuffer } from 'hyparquet-writer';

import { ParquetFolder } from '@eltjs/sdk-parquet-files';

const root = await mkdtemp(join(tmpdir(), 'parquet-folder-'));

// Another program writes the files. The fixed time keeps the output the same.
async function exportFile(path: string, columnData: ColumnSource[]) {
  const file = join(root, path);
  await mkdir(dirname(file), { recursive: true });
  await writeFile(file, new Uint8Array(parquetWriteBuffer({ columnData })));
  const written = new Date('2025-02-01T00:00:00Z');
  await utimes(file, written, written);
}

try {
  await exportFile('orders/year=2024/month=12/part-0.parquet', [
    { name: 'id', type: 'INT32', data: [1, 2], nullable: false },
    { name: 'total', type: 'DOUBLE', data: [12.5, 40], nullable: false },
  ]);
  await exportFile('orders/year=2025/month=01/part-0.parquet', [
    { name: 'id', type: 'INT64', data: [3n, 4n, 5n], nullable: false },
    { name: 'total', type: 'DOUBLE', data: [8, 19.9, 3], nullable: false },
    {
      name: 'coupon',
      type: 'STRING',
      data: ['WINTER', 'WINTER', 'NEW'],
      nullable: false,
    },
  ]);
  await writeFile(join(root, 'orders', '_SUCCESS'), '');

  const folder = new ParquetFolder({ root, globs: ['orders/**/*.parquet'] });
  const listing = await folder.list();

  console.log('Partition keys:', listing.partitionKeys);
  for (const file of listing.files) {
    await using opened = await file.open();
    console.log(`\n${file.path}`);
    console.log('  partition:  ', Object.fromEntries(file.partition));
    console.log('  rows:       ', opened.parquet.rowCount);
    console.log('  fingerprint:', opened.fingerprint);
  }

  const { merged, clashes } = await listing.columns();
  console.log('\nColumns of all files:');
  for (const { name, nullable, type } of merged)
    console.log(`  ${name}: nullable ${nullable},`, JSON.stringify(type));
  console.log('Clashes:', clashes);

  try {
    new ParquetFolder({ root, globs: ['./orders/**/*.parquet'] });
  } catch (error) {
    if (!(error instanceof TypeError)) throw error;
    console.log(`\n${error.name}: ${error.message}`);
  }
} finally {
  await rm(root, { recursive: true });
}
```

Output (the program sets the modification time of each file, so the output is the same in each run; another version of `hyparquet-writer` can write other bytes, which changes the fingerprints):

```
Partition keys: [ 'year', 'month' ]

orders/year=2024/month=12/part-0.parquet
  partition:   { year: '2024', month: '12' }
  rows:        2
  fingerprint: 262:1738368000000000000:7eTiYaSzJDLrhjka85hWmTmWlpwdVI7BPlmf10XWDgc:["month","12"]:["year","2024"]

orders/year=2025/month=01/part-0.parquet
  partition:   { year: '2025', month: '01' }
  rows:        3
  fingerprint: 406:1738368000000000000:P80kqDI6wcuMHnlSZ1RaCDyJEY2oDmylQjXysPZPe6c:["month","01"]:["year","2025"]

Columns of all files:
  id: nullable false, {"kind":"integer","signed":true,"physical":{"name":"INT64"},"bitWidth":64}
  total: nullable false, {"kind":"float","physical":{"name":"DOUBLE"},"bitWidth":64}
  coupon: nullable true, {"kind":"string","physical":{"name":"BYTE_ARRAY"}}
Clashes: []

TypeError: The glob "./orders/**/*.parquet" has an empty, "." or ".." part, so it can miss files: write it from the root down, such as "*.parquet" or "data/**/*.parquet"
```

## What the output shows

- **The listing has only the files that the glob matches.** `_SUCCESS` is not there. With globs, the files are in the byte order of their paths.
- **With globs, the partition values are the texts of the folder names.** The month is `'01'`, not `1`, because the path does not say a type.
- **The fingerprint has the size in bytes, the modification time in nanoseconds since 1970, the footer digest, and then each partition value with its key.** The fingerprint has the keys sorted, so `month` comes before `year`. With globs, `partitionKeys` keeps the order of the path, so `year` comes first there. Keep the fingerprint, and compare it with the one that the file has in the next listing. When it is another one, read the file again: its content can be another, or it has other partition values. See [manifest.test.ts](../../src/manifest.test.ts).
- **The merged type holds the values of both files.** `id` is a 32-bit integer in the first file and a 64-bit integer in the second, so the merged column has 64 bits.
- **A column that a file does not have is nullable.** Both files require their columns, but only the second file has `coupon`.
- **The glob `./orders/**/*.parquet` is refused.** No path of a listing has a `.` part, so the glob would match no file and give no error. The constructor throws a `TypeError` before anything reads the folder.

## Things to know

- **A fingerprint does not cover each row.** A rewrite that keeps the size, the modification time and the footer keeps the fingerprint, even when a value is another. The test for this limit is in [fingerprint.test.ts](../../src/fingerprint.test.ts).
- **`columns()` reads the footer of every file, and no row.** Its `byFile` has the fingerprint, the own columns and the `keyValueMetadata` of each file, by the `id` of the file. The `id` is the path and then the partition values, or the path alone for a file with no partition values. So get an entry with `byFile.get(file.id)`. When you need only those, do not open the files yourself.
- **Two types are an error when no type holds every value of both.** `columns()` throws a `ParquetColumnConflictError`, which names the column, the two types and their files. See [merged-columns.test.ts](../../src/merged-columns.test.ts).
- **With globs, the listing has partition keys only when every file has the same keys in the same order, and no path has a key twice.** If not, `partitionKeys` is empty and no file has a partition value. See [partitions.test.ts](../../src/partitions.test.ts).
- **A folder that cannot be read whole gives no listing.** `list()` throws a `ParquetFolderUnavailableError`, for example when the root is missing or a link leads to nothing. Do not take the files for deleted then. See [listing.test.ts](../../src/listing.test.ts).
- **A manifest is the other way to select the files.** It names each file with its partition values, and the folder names give none. The section about the manifest in the [README](../../README.md) shows how to use it.

The [README](../../README.md) describes the package, and the [glossary](../../CONTEXT.md) gives the meaning of each word.
