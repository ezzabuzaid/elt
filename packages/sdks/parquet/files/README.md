# @eltjs/sdk-parquet-files

Another program writes Parquet files into a folder, and your program wants to read them, and later to know what changed. This package reads such a folder: the files that your globs match or that your manifest names, a fingerprint of each file, the columns of all files united by name, the partition values of each file, and a gauge that says when the folder changed.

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
  147:1735603200000000000:rPeR8Ulao9gJMmDX2n5IeATqexgI9_XlRFYBDrwEjus:["year","2024"]
  [ 1 ]
  [ 2 ]
year=2025/orders.parquet
  260:1767139200000000000:Q0Wy4bnQRMb5q6HROAyXmxTYViRnNjGDFfy17n-QKPU:["year","2025"]
  [ 9007199254740993n, 'Amman' ]
```

- `root` is an absolute path with no `..` part. The globs and the `path` of each file are relative to it.
- With globs, `files` has each file once, in the byte order of the paths, also when two globs match it ([src/listing.test.ts](./src/listing.test.ts)). A [manifest](#name-the-files-with-a-manifest) gives its own order.
- `opened.parquet` is the `ParquetFile` of the codec, with its columns and its row groups. `await using` closes the file at the end of the block. A program that does not dispose it keeps the file open. A listing and `columns()` leave nothing open ([src/handles.test.ts](./src/handles.test.ts)).
- `list`, `open` and `columns` take a `signal`, and reject with its reason when it aborts. The signal of `open` also stops the later reads of that file.

## Select the files with globs

With `globs`, a file is in the listing when one of them matches its path. The tests compare listings with those of `fs.globSync` of Node.js ([src/listing.test.ts](./src/listing.test.ts)).

| Glob                    | Files                                                                          |
| ----------------------- | ------------------------------------------------------------------------------ |
| `*.parquet`             | in the root                                                                    |
| `**/*.parquet`          | in the root and in each folder below it, but not below a folder such as `.tmp` |
| `.tmp/*.parquet`        | in the folder `.tmp`                                                           |
| `{2023,2024}/*.parquet` | in the two folders                                                             |
| `a[*]b.parquet`         | the file `a*b.parquet`: a character in brackets is that character              |

A listing with globs goes through symbolic links to files and to folders, also out of the root. It does not go into a link that leads back to a folder that it came through, so a loop ends. A glob that matches nothing, or that names a folder that is not there, gives no files, and is no error.

`new ParquetFolder` throws a `TypeError` for a glob that could, with no error, leave files out or list files that you want to exclude ([src/expanded-globs.ts](./src/expanded-globs.ts)). These are examples:

- **A glob with an empty, `.` or `..` part**, such as `./*.parquet`, `/a.parquet`, `data/` or `{.,data}/*.parquet`. Write the glob from the root down: `*.parquet`.
- **A glob with a `\`.** Put the character after it in brackets, and write `/` between folders.
- **A glob with a `{` that gives no alternatives**, such as `{2024}/*.parquet`. Write `?` for a `{` in a name.
- **A glob with a `!` at the start**, also in an alternative of a brace, such as `!full/**` or `{*.parquet,!full/**}`. It excludes nothing, because a glob only includes. List the folders that you want, such as `data/**/*.parquet`, and write `?` for a `!` in a name. A `!` in another place, such as `[!d]*/*.parquet` or `a!b.parquet`, and a group such as `!(data)/*.parquet` are valid ([src/listing.test.ts](./src/listing.test.ts)).
- **A glob with a group that has no end or has a `/` in it**, such as `@(data/2024|x)/*.parquet`.
- **A glob of more than 1,000 characters, or whose braces stand for more than 1,000 globs.** Use `*`, or a glob for each folder.

## Name the files with a manifest

When a list says which files belong to the set, give it as `files` in place of `globs`. Such a list is a manifest, and a file that it names is a listed file. Each entry has the path of the file and its partition values. [ADR 0001](./docs/adr/0001-a-manifest-is-a-second-form-of-the-folder-and-its-files-carry-their-partition-values.md) has the reasons. In this program the second manifest names a file that is not there:

```ts title="list-manifest.ts"
import { resolve } from 'node:path';

import {
  MissingListedFileError,
  ParquetFolder,
} from '@eltjs/sdk-parquet-files';

const root = resolve('exports');
const listing = await new ParquetFolder({
  root,
  files: [
    { path: 'year=2025/orders.parquet', partition: { split: 'train' } },
    { path: 'year=2024/orders.parquet', partition: { split: 'train' } },
    { path: 'year=2024/orders.parquet', partition: { split: 'test' } },
  ],
}).list();

console.log(listing.partitionKeys);
for (const { id } of listing.files) console.log(id);

const unfinished = new ParquetFolder({
  root,
  files: [
    { path: 'year=2024/orders.parquet', partition: {} },
    { path: 'year=2023/orders.parquet', partition: {} },
  ],
});
try {
  await unfinished.list();
} catch (error) {
  if (!(error instanceof MissingListedFileError)) throw error;
  console.log(error.message.replace(root, 'exports'));
}
```

Output:

```
[ 'split' ]
year=2025/orders.parquet:["split","train"]
year=2024/orders.parquet:["split","train"]
year=2024/orders.parquet:["split","test"]
The folder of Parquet files at "exports" is unavailable: it has no file at the listed path "year=2023/orders.parquet" (missing: 1 of 2 listed paths)
```

- `files` of the listing has one file for each entry, in the order of the manifest, and no other file of the folder ([src/manifest.test.ts](./src/manifest.test.ts)).
- The `id` says which file of the listing it is: its path, then `:["key","value"]` for each partition value, with the keys sorted. With no partition values it is the path alone. Files that globs match have an `id` of the same form.
- One path can be there again with other partition values. It is then two files, with two ids and two fingerprints ([src/manifest.test.ts](./src/manifest.test.ts)).
- When nothing is at a listed path, the listing fails with a `MissingListedFileError`. With globs, a file that is not there is only absent from the listing.
- A path is the text of a name, so `a[1].parquet` is the file with that name. A listed path can go through a symbolic link, also out of the root ([src/manifest.test.ts](./src/manifest.test.ts)).

`new ParquetFolder` throws a `TypeError` for a manifest with one of these entries ([src/manifest.test.ts](./src/manifest.test.ts)):

- **A path with an empty, `.` or `..` part**, such as `./a.parquet` or `../a.parquet`.
- **An entry that is there twice**, with the same path and the same partition values.
- **An entry with other partition keys than the first entry.**

## Tell a changed file by its fingerprint

The `fingerprint` of an open file is its size, its modification time in nanoseconds and its footer digest, then `:["key","value"]` for each partition value, with the keys sorted. Save it with the rows that you load. When the next one is equal, skip the file:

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
- Another fingerprint does not prove that a row changed in the file. The program above changes only the modification time.
- The fingerprint also changes when the partition values of the file change, although nothing wrote the file ([src/manifest.test.ts](./src/manifest.test.ts)). With globs, one more file whose folder names have other keys, or none, is enough: no file of the set then has partition values, so each `id` and each fingerprint that had them changes ([src/hive-partitions.ts](./src/hive-partitions.ts)).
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
for (const [id, { columns }] of byFile)
  for (const { name, nullable, type } of columns)
    console.log(id, name, nullable, type);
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
year=2024/orders.parquet:["year","2024"] id true {
  kind: 'integer',
  physical: { name: 'INT32' },
  bitWidth: 32,
  signed: true
}
year=2025/orders.parquet:["year","2025"] id true {
  kind: 'integer',
  physical: { name: 'INT64' },
  bitWidth: 64,
  signed: true
}
year=2025/orders.parquet:["year","2025"] city true { kind: 'string', physical: { name: 'BYTE_ARRAY' } }
```

`merged` gives the type for a table that holds every file. The rows of one file have the types in `byFile`: the column `id` of 2024 is a number, and that of 2025 is a bigint.

The key of `byFile` is the `id` of the file, and not its path. `byFile` also has:

- The `fingerprint` of the file whose columns it gives. When a later `open` of that file in the same listing gives another one, the file was replaced, and its columns can be others.
- The `keyValueMetadata` of its footer, where the writer describes the file, as GeoParquet does under the key `geo`. A key can repeat ([src/footer-metadata.test.ts](./src/footer-metadata.test.ts)).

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

A tool that writes a partitioned set takes some columns out of the files and puts them in folder names `key=value`. [DuckDB calls this Hive partitioning](https://duckdb.org/docs/stable/data/partitioning/hive_partitioning). With globs, the partition values come from those folder names. With a manifest, they come only from its entries, and the folder names give none. `partitionKeys` has the keys, and each file has its values. This program uses globs:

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

- With globs, a value is text, because the path does not say a type: `01` stays `01`. It is null for `__HIVE_DEFAULT_PARTITION__`. Escapes such as `%20` are decoded ([src/partitions.test.ts](./src/partitions.test.ts)). With a manifest, a value is the text of the entry, and never null.
- With globs, a set has partition keys only when every file has the same keys in the same order, and no path has a key twice. In every other set, `partitionKeys` and each `partition` are empty. A manifest whose entries have different keys is refused.
- With globs, `partitionKeys` has the order of the path. With a manifest, it is sorted ([src/manifest.test.ts](./src/manifest.test.ts)).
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

With globs, save the `identity`, the `attachedFolders` and the paths of the files of each listing. Before you delete the rows of files that the next listing lacks, compare the two listings ([src/parquet-listing.ts](./src/parquet-listing.ts), [src/disks.test.ts](./src/disks.test.ts)). This table is for a place that had files and has none now. The files below an attached folder belong to that folder, and not to the root:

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
- With globs, `attachedFolders` has only the folders that a glob goes into. With a manifest, it has only those on the way to a listed file ([src/manifest.test.ts](./src/manifest.test.ts)).
- When `list` rejects, there is no listing to compare, so keep all the rows. For example, a glob reached a link that leads to nothing.

A manifest does not need this table. A listed file that is away with its disk fails the listing, and a file that the manifest does not name any more is not wanted, so delete its rows.

## Watch the folder for changes

`ParquetFolderVersion` is a gauge for the `ChangeWatcher` of [@zukhruf/async](https://www.npmjs.com/package/@zukhruf/async) (`npm install @zukhruf/async`). Its value, the version, changes when a file that the globs match, or that the manifest names, is added, removed, renamed or written. To read it, the package lists the folder and opens no file:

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

- The version of a folder that is unavailable is `undefined`, and the check does not fail. So the version changes when the folder goes away, and again when it is back. `list` then says why it is away ([src/parquet-folder-version.test.ts](./src/parquet-folder-version.test.ts)).
- With a manifest, the version is also `undefined` while a listed file is missing. It changes when the last missing file is there ([src/manifest.test.ts](./src/manifest.test.ts)).
- You can make the gauge while the folder is away. It reads nothing before the first check.
- A file that no glob matches, or that the manifest does not name, does not change the version.

## Walk the folder by a rule of your own

Some rules need more than a path, so no glob can say them. `LinkedFileSystem` gives your function a walk, which reads the folders below the root through links. Here a writer puts a file `_DONE` in a folder when all the files of the folder are there, and the program takes only the files of such folders:

```ts title="walk-exports.ts"
import { writeFile } from 'node:fs/promises';
import { posix, resolve } from 'node:path';

import { LinkedFileSystem, type LinkedWalk } from '@eltjs/sdk-parquet-files';

async function finished(walk: LinkedWalk, folder: string): Promise<string[]> {
  const entries = await walk.readDir(folder);
  const isDone = entries.some(({ name }) => name === '_DONE');
  const paths: string[] = [];
  for (const { name, isDirectory } of entries) {
    const path = posix.join(folder, name);
    if (isDirectory) paths.push(...(await finished(walk, path)));
    else if (isDone && name.endsWith('.parquet') && (await walk.isFile(path)))
      paths.push(path);
  }
  return paths;
}

await writeFile('exports/year=2024/_DONE', '');

const folder = new LinkedFileSystem(resolve('exports'), undefined);
const { found } = await folder.atOneMoment((walk) => finished(walk, '.'));
console.log(found);
```

Output:

```
[ 'year=2024/orders.parquet' ]
```

- `atOneMoment` gives what your function returns as `found`, with the `identity` and the `attachedFolders` that a listing has. The second argument of the constructor is a signal, or `undefined`.
- Each call of `atOneMoment` makes a walk of its own. A walk keeps what it read of a folder, and the next call sees the folder as it is then ([src/linked-file-system.test.ts](./src/linked-file-system.test.ts)). [ADR 0002](./docs/adr/0002-the-walk-through-links-is-exported-and-each-listing-makes-its-own.md) has the reasons.
- `isDirectory` is also true for a link to a folder, and for a link that leads to nothing. To read the second one fails, so your rule must leave out its name if it can be ignored. It is false for a link that leads back to a folder that the walk came through, so a loop ends.
- After your function, `atOneMoment` looks at the root and at the attached folders that the walk went through. When another folder took the place of one of them, it rejects with a `ParquetFolderUnavailableError`, also when your function failed ([src/linked-file-system.test.ts](./src/linked-file-system.test.ts)). It does not compare a plain folder: see [What the package does not do](#what-the-package-does-not-do).

## Errors

| Error                           | When                                                                                                                                                                                                                                                                                                                                                                                                   |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `TypeError`                     | At `new ParquetFolder` and `new LinkedFileSystem`: the root is not an absolute path or has a `..` part. At `new ParquetFolder` also: a glob or an entry of the manifest is refused.                                                                                                                                                                                                                    |
| `MissingListedFileError`        | At `list` with a manifest: the folder can be read, but nothing, or a folder, is at a listed path. For example, a download has not brought the file yet. Delete nothing. The message has the first such path and says how many are missing. It is a subclass of `ParquetFolderUnavailableError`, so test for it first.                                                                                  |
| `ParquetFolderUnavailableError` | At `list` and `atOneMoment`: the folder cannot be read whole, so delete nothing. The root is missing, refused or not a folder. Or another folder took the place of the root or of an attached folder meanwhile. Or a glob, a listed path or a walk reached a folder that the system refuses, or a link that leads to nothing. Or a glob or a walk reached a name that is not UTF-8. It has the `root`. |
| `ParquetColumnConflictError`    | At `columns`: two files give one column two types, and no type holds every value of both. `columnPath` has the names from the column down to the value, such as `['items', 'element', 'price']`. `types` has the two types, each with a `file` that gives it: a path, and not an `id`.                                                                                                                 |
| `RepeatedParquetColumnError`    | At `columns`: one file has two columns of one name. It has the `column` and the `file`, a path.                                                                                                                                                                                                                                                                                                        |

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

- **It does not list a part of a folder that it cannot read whole.** One link that leads to nothing fails the whole listing when a glob or a listed path reaches it, because the files behind it are perhaps not deleted. A link that no glob reaches fails nothing ([src/listing.test.ts](./src/listing.test.ts)).
- **It does not see that a program swaps a plain folder below the root during a listing.** A plain folder is one that is not attached. When a program renames it away and back meanwhile, its files can be missing from a listing with globs, or from a walk, with no error (#11036). With a manifest, a listed file that is not found is always an error.
- **It does not go into a folder whose name starts with a dot, unless the glob has that dot**. This is about globs only: a listed path and a walk can go into it. So `**/*.parquet` lists its files beside a `.Trashes` that the system refuses ([src/listing.test.ts](./src/listing.test.ts)).
- **It does not prove that two files have equal rows.** A file can be written again with the same size, the same modification time and the same footer. Then its fingerprint stays the same, although a value changed. Statistics in the footer do not prevent this, because they give only the smallest and the largest value of a column ([src/fingerprint.test.ts](./src/fingerprint.test.ts)).
- **It does not take a sample of the files for the columns.** `columns()` opens every file, one after the other, so a column that only one file has is not lost ([src/merged-columns.test.ts](./src/merged-columns.test.ts)).
- **It does not change a value to the merged type.** The rows have the types of their own file, in `byFile`.
- **It does not delete rows or remember a listing.** The caller saves what it compares.
- **It does not read a remote store.** The root is a path of the file system.

## Who uses it

| Consumer                                                                                          | How                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     | Record |
| ------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------ |
| [`@eltjs/source-parquet-files`](../../../sources/parquet/files/src/parquet-source.ts)             | Makes a stream of each table: a [`GlobbedTable`](../../../sources/parquet/files/src/globbed-table.ts) gives globs to `ParquetFolder`, and a [`ListedTable`](../../../sources/parquet/files/src/listed-table.ts) gives it a manifest. The fields come from `columns()`. [`ParquetFilesSource`](../../../sources/parquet/files/src/parquet-files-source.ts) takes its change signal from `ParquetFolderVersion`. Where the folder, and not a manifest, says which files there are, [`folder-state.ts`](../../../sources/parquet/files/src/folder-state.ts) compares `identity` and `attachedFolders` with those of the last pass before rows are deleted. | #10078 |
| [`@eltjs/sdk-hugging-face-dataset`](../../hugging-face/dataset/src/written-files.ts)              | Finds the files of a dataset folder that a program wrote, with a walk of `LinkedFileSystem`. Its rule leaves out `.git` and `.cache/huggingface`, and takes every other file.                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | #10078 |
| [`@eltjs/source-hugging-face-dataset`](../../../sources/hugging-face/dataset/src/config-table.ts) | Gives the files of each config through `ListedTable`, with the split as a partition value. The list is a manifest, but for a folder that a program wrote, [`WrittenConfigTable`](../../../sources/hugging-face/dataset/src/written-config-table.ts) gives it as a scan. It reads the column comments from `keyValueMetadata`. It calls a `MissingListedFileError` transient, so that a later try can find the file ([source](../../../sources/hugging-face/dataset/src/hugging-face-dataset-source.ts)).                                                                                                                                                | #10078 |

## API

`ParquetFile`, `ParquetField`, `ParquetType`, `ParquetKeyValue` and `ParquetReadOptions` are types of `@eltjs/codec-parquet`. `Gauge` is a class of `@zukhruf/async`, and `FileSystem`, which has `readDir`, is an interface of `@zukhruf/fs`. A program makes only a `ParquetFolder`, a `ParquetFolderVersion` and a `LinkedFileSystem` itself, so the block leaves out the other constructors.

```ts
class ParquetFolder {
  constructor(options: ParquetFolderOptions);
  readonly root: string;
  list(options?: { readonly signal?: AbortSignal }): Promise<ParquetListing>;
}

type ParquetFolderOptions = { readonly root: string } & (
  | {
      readonly globs: readonly [string, ...string[]];
      readonly files?: never;
    }
  | {
      readonly files: readonly [ListedParquetFile, ...ListedParquetFile[]];
      readonly globs?: never;
    }
);

interface ListedParquetFile {
  readonly path: string;
  readonly partition: Readonly<Record<string, string>>;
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
  readonly id: string;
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
  readonly keyValueMetadata: readonly ParquetKeyValue[];
}

class ParquetFolderVersion extends Gauge<string | undefined> {
  constructor(folder: ParquetFolder);
}

class LinkedFileSystem {
  constructor(root: string, signal: AbortSignal | undefined);
  readonly root: string;
  atOneMoment<T>(read: (walk: LinkedWalk) => Promise<T>): Promise<{
    readonly identity: string;
    readonly attachedFolders: ReadonlyMap<string, AttachedFolder>;
    readonly found: T;
  }>;
}

interface LinkedWalk extends FileSystem {
  readonly root: string;
  isFile(path: string): Promise<boolean>;
}

class ParquetFolderUnavailableError extends Error {
  readonly root: string;
}

class MissingListedFileError extends ParquetFolderUnavailableError {}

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

**Decisions**

- [ADR 0001](./docs/adr/0001-a-manifest-is-a-second-form-of-the-folder-and-its-files-carry-their-partition-values.md): a manifest is a second form of the folder, and its files carry their partition values.
- [ADR 0002](./docs/adr/0002-the-walk-through-links-is-exported-and-each-listing-makes-its-own.md): the walk through links is exported, and each listing makes its own.

**Copied code**

- [Code copied between packages](./docs/copied-code.md): which folder is at a path.
