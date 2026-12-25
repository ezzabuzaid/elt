# @eltjs/sdk-parquet-files

Another program writes Parquet files into a folder, and your program wants to read them, and later to know what changed. This package reads such a folder: the files that your globs match, a fingerprint of each file, the columns of all files united by name, the values in folder names such as `year=2024`, and a gauge that says when the folder changed.

A caller often deletes the rows of a file that is no longer in the folder. So a folder that the package cannot read whole is an error, and not a shorter list. A listing also says which folders can be away with their disk. The package keeps no state, and it does not say what the rows mean. It reads each file with [@eltjs/codec-parquet](../../../codecs/parquet/README.md), which gives each value as the file stores it.

The words in these documents have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md).

## Use it

```sh
npm install @eltjs/sdk-parquet-files
```

The package has ES modules only. This repository runs it on Node.js 26.

The examples read `exports`, a folder with one file for each year. This program writes it with [hyparquet-writer](https://www.npmjs.com/package/hyparquet-writer) (`npm install hyparquet-writer`). It sets the modification time of each file, so that the output below stays the same:

```ts title="write-exports.ts"
import { mkdir, utimes, writeFile } from 'node:fs/promises';

import { type ColumnSource, parquetWriteBuffer } from 'hyparquet-writer';

async function write(folder: string, columnData: ColumnSource[], day: string) {
  await mkdir(folder, { recursive: true });
  const path = `${folder}/orders.parquet`;
  await writeFile(path, new Uint8Array(parquetWriteBuffer({ columnData })));
  await utimes(path, new Date(day), new Date(day));
}

await write(
  'exports/year=2024',
  [{ name: 'id', type: 'INT32', data: [1, 2] }],
  '2024-12-31',
);
await write(
  'exports/year=2025',
  [
    { name: 'id', type: 'INT64', data: [9007199254740993n] },
    { name: 'city', type: 'STRING', data: ['Amman'] },
  ],
  '2025-12-31',
);
```

`list` finds the files, and `open` opens one of them:

```ts title="list-exports.ts"
import { resolve } from 'node:path';

import { ParquetFolder } from '@eltjs/sdk-parquet-files';

const folder = new ParquetFolder({
  root: resolve('exports'),
  globs: ['**/*.parquet'],
});
const listing = await folder.list();

for (const file of listing.files) {
  await using opened = await file.open();
  console.log(file.path);
  console.log(' ', opened.fingerprint);
  for (const group of opened.parquet.rowGroups)
    for (const row of await group.rows()) console.log(' ', row);
}
```

Output, with files from hyparquet-writer 0.18.12:

```
year=2024/orders.parquet
  147:1735603200000000000:rPeR8Ulao9gJMmDX2n5IeATqexgI9_XlRFYBDrwEjus
  [ 1 ]
  [ 2 ]
year=2025/orders.parquet
  260:1767139200000000000:Q0Wy4bnQRMb5q6HROAyXmxTYViRnNjGDFfy17n-QKPU
  [ 9007199254740993n, 'Amman' ]
```

- `root` is an absolute path with no `..` part. The globs and the `path` of each file are relative to it.
- `files` has each file once, in the byte order of the paths, also when two globs match it ([src/listing.test.ts](./src/listing.test.ts)).
- `opened.parquet` is the `ParquetFile` of the codec, with its columns and its row groups. `await using` closes the file at the end of the block. A program that does not dispose it keeps the file open. A listing and `columns()` leave nothing open ([src/handles.test.ts](./src/handles.test.ts)).
- `list`, `open` and `columns` take a `signal`, and reject with its reason when it aborts. The signal of `open` also stops the later reads of that file.

## Select the files with globs

A file is in the listing when one of the `globs` matches its path. The tests compare listings with those of `fs.globSync` of Node.js ([src/listing.test.ts](./src/listing.test.ts)).

| Glob                    | Files                                                                          |
| ----------------------- | ------------------------------------------------------------------------------ |
| `*.parquet`             | in the root                                                                    |
| `**/*.parquet`          | in the root and in each folder below it, but not below a folder such as `.tmp` |
| `.tmp/*.parquet`        | in the folder `.tmp`                                                           |
| `{2023,2024}/*.parquet` | in the two folders                                                             |
| `a[*]b.parquet`         | the file `a*b.parquet`: a character in brackets is that character              |

A listing goes through symbolic links to files and to folders. It does not go into a link that leads back to a folder that it came through, so a loop ends. A folder that a glob names and that is not there has no files, and is no error.

`new ParquetFolder` throws a `TypeError` for a glob that could, with no error, leave files out or list files that you want to exclude ([src/expanded-globs.ts](./src/expanded-globs.ts)). These are examples:

- **A glob with an empty, `.` or `..` part**, such as `./*.parquet`, `/a.parquet`, `data/` or `{.,data}/*.parquet`. Write the glob from the root down: `*.parquet`.
- **A glob with a `\`.** Put the character after it in brackets, and write `/` between folders.
- **A glob with a `{` that gives no alternatives**, such as `{2024}/*.parquet`. Write `?` for a `{` in a name.
- **A glob with a `!` at the start**, also in an alternative of a brace, such as `!full/**` or `{*.parquet,!full/**}`. It excludes nothing, because a glob only includes. List the folders that you want, such as `data/**/*.parquet`, and write `?` for a `!` in a name. A `!` in another place, such as `[!d]*/*.parquet` or `a!b.parquet`, and a group such as `!(data)/*.parquet` are valid ([src/listing.test.ts](./src/listing.test.ts)).
- **A glob with a group that has no end or has a `/` in it**, such as `@(data/2024|x)/*.parquet`.
- **A glob of more than 1,000 characters, or whose braces stand for more than 1,000 globs.** Use `*`, or a glob for each folder.

## Tell a changed file by its fingerprint

The `fingerprint` of an open file is its size, its modification time in nanoseconds and its footer digest. Save it with the rows that you load. When the next one is equal, skip the file:

```ts title="find-changes.ts"
import { utimes } from 'node:fs/promises';
import { resolve } from 'node:path';

import { ParquetFolder } from '@eltjs/sdk-parquet-files';

const folder = new ParquetFolder({
  root: resolve('exports'),
  globs: ['**/*.parquet'],
});

async function fingerprints(): Promise<Map<string, string>> {
  const found = new Map<string, string>();
  for (const file of (await folder.list()).files) {
    await using opened = await file.open();
    found.set(file.path, opened.fingerprint);
  }
  return found;
}

const last = await fingerprints();
const later = new Date('2026-01-01');
await utimes('exports/year=2025/orders.parquet', later, later);

for (const [path, fingerprint] of await fingerprints())
  console.log(path, fingerprint === last.get(path) ? 'the same' : 'changed');
```

Output:

```
year=2024/orders.parquet the same
year=2025/orders.parquet changed
```

- To give the fingerprint, `open` reads the footer and no row.
- A copy of the folder that keeps the modification times keeps the fingerprints ([src/fingerprint.test.ts](./src/fingerprint.test.ts)).
- Another fingerprint does not prove that a row changed. The program above changes only the modification time.
- An equal fingerprint does not prove equal rows: see [What the package does not do](#what-the-package-does-not-do).

## Unite the columns of all files

The files of one folder can have different columns. `columns()` reads the footer of every file, and no row. `merged` has the columns of all files, united by name, in the order in which they first appear:

```ts title="read-columns.ts"
import { resolve } from 'node:path';

import { ParquetFolder } from '@eltjs/sdk-parquet-files';

const listing = await new ParquetFolder({
  root: resolve('exports'),
  globs: ['**/*.parquet'],
}).list();
const { merged, byFile } = await listing.columns();

for (const { name, nullable, type } of merged)
  console.log('merged', name, nullable, type);
for (const [path, { columns }] of byFile)
  for (const { name, nullable, type } of columns)
    console.log(path, name, nullable, type);
```

Output:

```
merged id true {
  kind: 'integer',
  signed: true,
  physical: { name: 'INT64' },
  bitWidth: 64
}
merged city true { kind: 'string', physical: { name: 'BYTE_ARRAY' } }
year=2024/orders.parquet id true {
  kind: 'integer',
  physical: { name: 'INT32' },
  bitWidth: 32,
  signed: true
}
year=2025/orders.parquet id true {
  kind: 'integer',
  physical: { name: 'INT64' },
  bitWidth: 64,
  signed: true
}
year=2025/orders.parquet city true { kind: 'string', physical: { name: 'BYTE_ARRAY' } }
```

`merged` gives the type for a table that holds every file. The rows of one file have the types in `byFile`: the `id` of 2024 is a number, and the `id` of 2025 is a bigint. `byFile` also has the `fingerprint` of the file whose columns it gives. When a later `open` gives another one, the file was replaced, and its columns can be others.

A merged column is nullable when one file lacks the column, or lets it be null. Its type is the narrowest one that holds every value of each file ([src/merged-columns.test.ts](./src/merged-columns.test.ts)):

| Types that differ       | Merged type                                                                                                 |
| ----------------------- | ----------------------------------------------------------------------------------------------------------- |
| integers                | the integer that holds both: UINT8 and INT8 give INT16. UINT64 and a signed integer conflict                |
| floats                  | the wider one                                                                                               |
| decimals                | the most digits before the point and the most after it: DECIMAL(9, 0) and DECIMAL(9, 4) give DECIMAL(13, 4) |
| times, or timestamps    | the finer unit. One in UTC and one of no zone conflict                                                      |
| bytes                   | bytes of any length                                                                                         |
| lists, maps, or groups  | the same rules for the element, for the key and the value, or for each field                                |
| `null` and another type | the other type                                                                                              |
| any other two types     | conflict, such as an integer and a float, an integer and a decimal, a text and bytes, or two variants       |

For a conflict, `columns()` rejects with a `ParquetColumnConflictError`. An INT64 and a DOUBLE conflict because a DOUBLE cannot hold `9007199254740993`.

## Read the values in the folder names

A tool that writes a partitioned set takes some columns out of the files and puts them in folder names `key=value`. [DuckDB calls this Hive partitioning](https://duckdb.org/docs/stable/data/partitioning/hive_partitioning). `partitionKeys` has the keys, and each file has its values:

```ts title="read-partitions.ts"
import { resolve } from 'node:path';

import { ParquetFolder } from '@eltjs/sdk-parquet-files';

const listing = await new ParquetFolder({
  root: resolve('exports'),
  globs: ['**/*.parquet'],
}).list();

console.log(listing.partitionKeys);
for (const { path, partition } of listing.files) console.log(path, partition);

const { clashes } = await listing.columns();
console.log(clashes);
```

Output:

```
[ 'year' ]
year=2024/orders.parquet Map(1) { 'year' => '2024' }
year=2025/orders.parquet Map(1) { 'year' => '2025' }
[]
```

- A value is always text, because the path does not say a type: `01` stays `01`. It is null for `__HIVE_DEFAULT_PARTITION__`. Escapes such as `%20` are decoded ([src/partitions.test.ts](./src/partitions.test.ts)).
- A set has partition keys only when every file has the same keys in the same order, and no path has a key twice. In every other set, `partitionKeys` and each `partition` are empty.
- A partition key is not a merged column. `clashes` lists each partition key that is also the name of a merged column, in the same case. A row can then have two values for one name, and you decide which one it gets.

## Tell deleted files from a disk that is away

When a disk is not mounted, an empty folder can be in its place. Its files then look deleted. A listing gives a folder identity for the root, and for each attached folder below it. An attached folder is one that a link leads to, or one that is on another device than the folder that holds it. When the identity is another one, another folder is at that path:

```ts title="find-away.ts"
import { cp, mkdir, rename, symlink } from 'node:fs/promises';
import { resolve } from 'node:path';

import { ParquetFolder } from '@eltjs/sdk-parquet-files';

// `disk` stands for the place where a disk is mounted.
await cp('exports/year=2024', 'disk', { recursive: true });
await mkdir('shop');
await symlink('../disk', 'shop/archive');

const folder = new ParquetFolder({
  root: resolve('shop'),
  globs: ['**/*.parquet'],
});
const last = await folder.list();

// The disk goes away, and an empty folder is in its place.
await rename('disk', 'disk-away');
await mkdir('disk');
const now = await folder.list();

console.log(
  last.files.map(({ path }) => path),
  now.files.map(({ path }) => path),
);
console.log('root: the same folder?', now.identity === last.identity);
for (const [path, { by, identity }] of last.attachedFolders)
  console.log(
    `${path}, by a ${by}: the same folder?`,
    now.attachedFolders.get(path)?.identity === identity,
  );
```

Output:

```
[ 'archive/orders.parquet' ] []
root: the same folder? true
archive, by a link: the same folder? false
```

Save the `identity`, the `attachedFolders` and the paths of the files of each listing. Before you delete the rows of files that the next listing lacks, compare the two listings ([src/parquet-listing.ts](./src/parquet-listing.ts), [src/disks.test.ts](./src/disks.test.ts)). This table is for a place that had files and has none now. The files below an attached folder belong to that folder, and not to the root:

| Place                                           | The new listing has           | What to do                               |
| ----------------------------------------------- | ----------------------------- | ---------------------------------------- |
| The root                                        | the same `identity`           | Delete the rows: the files were deleted. |
| The root                                        | another `identity`            | Keep the rows: the files can be away.    |
| An attached folder                              | the same identity at its path | Delete the rows: the files were deleted. |
| An attached folder                              | another identity at its path  | Keep the rows: the files can be away.    |
| An attached folder whose last `by` was `device` | no entry at its path          | Keep the rows: the disk can be away.     |
| An attached folder whose last `by` was `link`   | no entry at its path          | Delete the rows: the link was deleted.   |

- When an attached folder is in another one that is away too, the outer one decides.
- When the root has another `identity` and the listing has no file at all, keep the rows of the attached folders too. The links in a root go away with it.
- `attachedFolders` has only the folders that a glob goes into.
- When a link leads to nothing, there is no listing to compare: `list` rejects with a `ParquetFolderUnavailableError`.

## Watch the folder for changes

`ParquetFolderVersion` is a gauge for the `ChangeWatcher` of [@zukhruf/async](https://www.npmjs.com/package/@zukhruf/async) (`npm install @zukhruf/async`). Its value, the version, changes when a file that the globs match is added, removed, renamed or written. To read it, the package lists the folder and opens no file:

```ts title="watch-exports.ts"
import { cp, rename } from 'node:fs/promises';
import { resolve } from 'node:path';

import { ChangeWatcher } from '@zukhruf/async';

import { ParquetFolder, ParquetFolderVersion } from '@eltjs/sdk-parquet-files';

const version = new ParquetFolderVersion(
  new ParquetFolder({ root: resolve('exports'), globs: ['**/*.parquet'] }),
);
const checks = new ChangeWatcher([version], {
  interval: 1_000,
  timeout: 60_000,
  clock: globalThis,
}).watch(AbortSignal.timeout(60_000));

const steps = [
  ['the first check', async () => {}],
  ['nothing happened', async () => {}],
  [
    'a file was added',
    () => cp('exports/year=2025', 'exports/year=2026', { recursive: true }),
  ],
  ['the folder went away', () => rename('exports', 'exports-away')],
  ['it is still away', async () => {}],
  ['the folder is back', () => rename('exports-away', 'exports')],
] as const;
for (const [name, step] of steps) {
  await step();
  const { value } = await checks.next();
  console.log(`${name}:`, value?.get(version)?.state);
}
await checks.return();
```

Output:

```
the first check: changed
nothing happened: unchanged
a file was added: changed
the folder went away: changed
it is still away: unchanged
the folder is back: changed
```

- A folder that is unavailable has the version `unavailable`, and the check does not fail. So the version changes when the folder goes away, and again when it is back. `list` then says why it is away ([src/parquet-folder-version.test.ts](./src/parquet-folder-version.test.ts)).
- You can make the gauge while the folder is away. It reads nothing before the first check.
- A file that no glob matches does not change the version.

## Errors

| Error                           | When                                                                                                                                                                                                                                                                                                                       |
| ------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `TypeError`                     | At `new ParquetFolder`: the root is not an absolute path or has a `..` part, or a glob is refused.                                                                                                                                                                                                                         |
| `ParquetFolderUnavailableError` | At `list`: the folder cannot be read whole, so delete nothing. The root is missing, refused or not a folder, or another folder took its place during the listing. Or a glob reached a folder that the system refuses, a link that leads to nothing, a disk that went away, or a name that is not UTF-8. It has the `root`. |
| `ParquetColumnConflictError`    | At `columns`: two files give one column two types, and no type holds every value of both. `columnPath` has the names from the column down to the value, such as `['items', 'element', 'price']`. `types` has the two types, each with a `file` that gives it.                                                              |
| `RepeatedParquetColumnError`    | At `columns`: one file has two columns of one name. It has the `column` and the `file`.                                                                                                                                                                                                                                    |

These errors pass through unchanged:

- **`ENOENT` of the file system**, at `open` and `columns`, for a file that went away after the listing. List the folder again.
- **The errors of [@eltjs/codec-parquet](../../../codecs/parquet/README.md#errors)**, at `open` and `columns`, such as `NotParquetError` for a file that is not Parquet, or `UnfinishedParquetError` for one that a writer has not finished. One such file fails `columns` for the whole listing.
- **Other errors of the file system**, such as `ENAMETOOLONG`. A check of the gauge fails with it too.
- **The reason of a signal**, such as an `AbortError`.

This program imports an error class of the codec (`npm install @eltjs/codec-parquet`):

```ts title="read-errors.ts"
import { writeFile } from 'node:fs/promises';
import { basename, resolve } from 'node:path';

import { NotParquetError } from '@eltjs/codec-parquet';
import {
  ParquetFolder,
  ParquetFolderUnavailableError,
} from '@eltjs/sdk-parquet-files';

await writeFile('orders.csv', 'id,total\n1,19.99\n');

for (const [root, glob] of [
  [resolve('.'), './*.parquet'],
  ['/no/such/folder', '*.parquet'],
  [resolve('.'), '*.csv'],
] as const) {
  try {
    const listing = await new ParquetFolder({ root, globs: [glob] }).list();
    await listing.columns();
  } catch (error) {
    if (error instanceof ParquetFolderUnavailableError)
      console.log(`delete nothing: ${error.message}`);
    else if (error instanceof NotParquetError)
      console.log(`not a Parquet file: ${basename(error.path)}`);
    else console.log(String(error));
  }
}
```

Output:

```
TypeError: The glob "./*.parquet" has an empty, "." or ".." part, so it can miss files: write it from the root down, such as "*.parquet" or "data/**/*.parquet"
delete nothing: The folder of Parquet files at "/no/such/folder" is unavailable: ENOENT: no such file or directory, opendir '/no/such/folder'
not a Parquet file: orders.csv
```

## What the package does not do

- **It does not list a part of a folder that it cannot read whole.** One link that leads to nothing fails the whole listing, because the files behind it are perhaps not deleted. A link that no glob reaches fails nothing ([src/listing.test.ts](./src/listing.test.ts)).
- **It does not stay out of folders whose name starts with a dot.** `**` lists no file below `.Trashes`, but it still goes into that folder. When the system refuses the folder, the listing fails (#10249). Start the glob with the folder that you want, such as `data/**/*.parquet`.
- **It does not prove that two files have equal rows.** A file can be written again with the same size, the same modification time and the same footer. Then its fingerprint stays the same, although a value changed. Statistics in the footer do not prevent this, because they give only the smallest and the largest value of a column ([src/fingerprint.test.ts](./src/fingerprint.test.ts)).
- **It does not take a sample of the files for the columns.** `columns()` opens every file, one after the other, so a column that only one file has is not lost ([src/merged-columns.test.ts](./src/merged-columns.test.ts)).
- **It does not change a value to the merged type.** The rows have the types of their own file, in `byFile`.
- **It does not delete rows or remember a listing.** The caller saves what it compares.
- **It does not read a remote store.** The root is a path of the file system.

## Who uses it

| Consumer                                                                                    | How                                                                                                                                                                                                                           | Record |
| ------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ |
| [`@eltjs/source-parquet-files`](../../../sources/parquet/files/src/parquet-files-source.ts) | Makes a stream of each set of files. It takes the fields from `columns()` and the change signal from `ParquetFolderVersion`. It compares `identity` and `attachedFolders` with those of the last pass before it deletes rows. | #10078 |

## API

`ParquetFile`, `ParquetField`, `ParquetType` and `ParquetReadOptions` are types of `@eltjs/codec-parquet`. `Gauge` is a class of `@zukhruf/async`. A program makes only a `ParquetFolder` and a `ParquetFolderVersion` itself, so the block leaves out the other constructors.

```ts
class ParquetFolder {
  constructor(options: ParquetFolderOptions);
  readonly root: string;
  readonly globs: readonly [string, ...string[]];
  list(options?: { readonly signal?: AbortSignal }): Promise<ParquetListing>;
}

interface ParquetFolderOptions {
  readonly root: string;
  readonly globs: readonly [string, ...string[]];
}

class ParquetListing {
  readonly identity: string;
  readonly attachedFolders: ReadonlyMap<string, AttachedFolder>;
  readonly files: readonly ParquetFolderFile[];
  readonly partitionKeys: readonly string[];
  columns(options?: ParquetReadOptions): Promise<ParquetFolderColumns>;
}

interface AttachedFolder {
  readonly by: 'link' | 'device';
  readonly identity: string;
}

class ParquetFolderFile {
  readonly path: string;
  readonly partition: ParquetPartition;
  open(options?: ParquetReadOptions): Promise<OpenParquetFolderFile>;
}

type ParquetPartition = ReadonlyMap<string, string | null>;

class OpenParquetFolderFile implements AsyncDisposable {
  readonly parquet: ParquetFile;
  readonly fingerprint: string;
  [Symbol.asyncDispose](): Promise<void>;
}

interface ParquetFolderColumns {
  readonly merged: readonly ParquetField[];
  readonly byFile: ReadonlyMap<string, ParquetFileColumns>;
  readonly clashes: readonly string[];
}

interface ParquetFileColumns {
  readonly fingerprint: string;
  readonly columns: readonly ParquetField[];
}

class ParquetFolderVersion extends Gauge<string> {
  constructor(folder: ParquetFolder);
}

class ParquetFolderUnavailableError extends Error {
  readonly root: string;
}

class ParquetColumnConflictError extends Error {
  readonly columnPath: ParquetColumnPath;
  readonly types: readonly [ParquetTypeInFile, ParquetTypeInFile];
}

type ParquetColumnPath = readonly [string, ...string[]];

interface ParquetTypeInFile {
  readonly file: string;
  readonly type: ParquetType;
}

class RepeatedParquetColumnError extends Error {
  readonly column: string;
  readonly file: string;
}
```

## Documentation

**Recipes**

- [List a folder of Parquet files and see what each file holds](./docs/recipes/list-a-folder-of-parquet-files-and-see-what-each-file-holds.md)

**Copied code**

- [Code copied between packages](./docs/copied-code.md): which folder is at a path, and the gauge value of a store that is away.
