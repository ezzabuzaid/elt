# @eltjs/source-local-directory

The source of the files in folders on this machine. Each file becomes one row with its path, its size and its times, and a copy can take the file itself, as text or as a stored file. The source lists each folder in full on each pass, loads what changed, and deletes the rows of the files that are gone. It runs on macOS and Linux.

The words in these documents have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md), and the glossary of [elt](../../../elt/CONTEXT.md) for the words of all of elt.

## Use it

```sh
npm install @eltjs/source-local-directory @eltjs/elt @eltjs/elt-sqlite @zukhruf/async @zukhruf/sqlite-open
```

```ts
import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { DirectorySource } from '@eltjs/source-local-directory/directory-source';

const folders = new DirectorySource({
  directories: ['/Users/me/notes', '/Users/me/papers'],
  exclude: ['**/node_modules'],
});
const sqlite = new SQLiteDestination({ path: './device.sqlite' });
{
  // The tables that elt keeps in the file.
  using database = open(sqlite.path);
  warehouse.apply(database, { rows: 'keep' });
}
const pipeline = new Pipeline({
  history: new SQLiteSyncHistory(),
  clock: globalThis,
  admission: new SemaphoreSlim(1),
  connections: [
    new Connection({
      name: 'folders',
      source: folders,
      destination: sqlite,
      steps: [
        new Copy(folders.files, sqlite.table('files'), {
          id: 'files',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
      ],
    }),
  ],
});
await pipeline.run();
```

```sql
SELECT path, size, mtime FROM files
WHERE directory = '/Users/me/papers' ORDER BY mtime DESC LIMIT 10;
```

## Choose the files

| Option        | Takes                                                                          | Default  |
| ------------- | ------------------------------------------------------------------------------ | -------- |
| `directories` | The absolute path of each folder. No folder is in another.                     | required |
| `globs`       | The files to list, by their path in the folder.                                | `['**']` |
| `exclude`     | The files and folders to leave out. The source never lists an excluded folder. | none     |

- The patterns are those of `path.matchesGlob` of Node. A name that starts with a dot matches only a pattern that has the dot, so `**` takes no `.git` and no `.env`.
- The source follows no symbolic link and gives no row for one.
- It does not read `.gitignore`.

## The files stream

| Field              | Holds                                                                                                 |
| ------------------ | ----------------------------------------------------------------------------------------------------- |
| `directory`        | The folder of `directories` that holds the file. It is the partition.                                 |
| `path`             | The path in that folder, with `/`.                                                                    |
| `size`             | The bytes of the file.                                                                                |
| `mtime`            | When the content was last written, to the nanosecond. A program can set it back.                      |
| `ctime`            | When the file or its record last changed, to the nanosecond. No program can set it.                   |
| `availableLocally` | False for an iCloud file that macOS has not downloaded. Such a file gives no text and no stored file. |

The primary key is `directory` and `path` ([ADR 0004](./docs/adr/0004-each-folder-is-a-partition-and-a-file-is-keyed-by-its-path.md)). A file that moves is a deletion and a new row.

## Read the text of the files

`folders.originals` is a file storage that copies no bytes. The stored ref names the original, so text extraction reads the file where it is ([ADR 0005](./docs/adr/0005-a-ref-to-an-original-names-the-state-of-the-file.md)):

```ts
const parser = new OfficeDocumentParser();
const files = sqlite.table('files', (c) => [
  c.text('directory'),
  c.text('path'),
  c
    .text('ref')
    .from(folders.files.file.accepting(parser).store(folders.originals)),
]);
const text = new ComputedDataset({
  into: sqlite,
  name: 'file_text',
  description: 'The text of each file.',
  from: [files],
  compute: new DocumentText({
    parser: () => parser,
    files: folders.originals,
    column: 'ref',
  }),
});
```

```sql
SELECT f.path FROM files f JOIN file_text t ON t.ref = f.ref
WHERE t.content LIKE '%invoice%';
```

To keep the files when the originals go, store them with `LocalFiles` or the file storage of the destination.

## Watch the folders

| System | What starts a pass                                                                                      | A change loads within                         |
| ------ | ------------------------------------------------------------------------------------------------------- | --------------------------------------------- |
| macOS  | Change events, checked every 10 seconds, the first check after the watch starts, and a timer every hour | 10 seconds and one pass; a lost event, 1 hour |
| Linux  | A timer every minute                                                                                    | 1 minute and one pass                         |

An event only starts a pass. The pass lists the folders, so a lost event delays a change and never loses it ([ADR 0001](./docs/adr/0001-each-pass-lists-the-whole-folder-and-an-event-only-starts-a-pass.md)).

## Errors

| Error                           | When                                                                                                                                                                                                                                                                                                         | Type                           |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------ |
| `DirectoryUnavailableError`     | A folder of `directories` is missing or refused, or another folder took its place and the pass could load no file of its own from it. A file on a disk below it is not its own. None of its rows change.                                                                                                     | `config`                       |
| `UnreadEntriesError`            | The pass could not read some folders, or may not read a file that the copy reads, or a name is not UTF-8, or a row cannot hold the time of a file, or, in an incremental copy, a disk below the folder is not there. The rest loaded, and the rows of what it could not read stay. The error names each one. | `config`                       |
| `ENOENT` of Node                | A file of a folder went away between its listing and its read. The next try loads the rest.                                                                                                                                                                                                                  | `transient`                    |
| `TypeError`                     | A folder is not an absolute path, is given two times, or is in another one.                                                                                                                                                                                                                                  | thrown when the source is made |
| `StoredFileMissingError` of elt | `originals` is asked for a file that changed, went away or is refused since its row was loaded. A text that the same parser made stays. With no text to keep, or with a new parser, only the text of that file fails, until the next pass.                                                                   | only its row fails             |

Each failure of a pass is of one folder of `directories`. In an incremental copy the others load. A full refresh replaces the table only when every folder loads, but a disk below a folder that is not there does not stop it. To make a pass complete again, give access to the folder or the file that the error names, or exclude it.

## What the package does not do

- **It does not read the rows inside a file.** A CSV or Parquet file is one row here.
- **A copy that reads a file gives no row for it when the system refused it from the start.** Only the error names the file. It loads when the process may read it, also when the file did not change ([ADR 0002](./docs/adr/0002-a-row-is-deleted-only-when-the-folder-that-held-its-file-was-read.md)). A copy that does not read the file has the row, for example when its parser does not accept the name.
- **It gives no rows for the files in an iCloud folder that is not on this Mac.** To list such a folder, macOS downloads it. The files get their rows when macOS has the folder.
- **It cannot tell each disk from another.** An empty ExFAT or FAT disk, or NFS 3 share, in the place of another one can delete the rows, since these disks have no birth time. So does a bind mount of the same disk on Linux that goes away, since it looks like a plain folder.
- **It does not wait less for a folder that never answers.** Such a network folder does not hold back the change signals of the others, but a pass that comes to it waits.
- **It does not ask again for the change signal of a folder that never answered.** The signal of that folder stays without an answer until the process starts again, also when you detach the folder (`umount -l`) and a healthy one is at the path. Each check of it fails, and a pass that you start still works.
- **It can take an empty SMB share for another disk.** Some servers give a birth time for the folder of the share that moves with each change in it. Deleted files lose their rows, but when every file of such a share is deleted, the rows stay and the error names the share. A new file on the share ends it.
- **It was not tested with the automounter of macOS.** It was tested on SMB and NFS shares on Linux and macOS, and with autofs on Linux.
- **It can miss a disk that comes or goes at the moment a pass lists its folder.** The rows below its path can then go, in that pass or in a later one. They load again with the next pass that finds their files.
- **It sees what the system lists.** A Mac can list a file of an SMB share for some time after the server itself deleted it. Its row stays as long.
- **It does not keep the rows of a disk that is away in a full refresh.** A full refresh keeps no state, so it replaces the table without these rows and gives no error. Use an incremental copy for a folder with disks in it.
- **It does not know that two paths are one folder.** A folder and a symbolic link to it, both in `directories`, give each file two rows.
- **It can miss an edit on a disk with coarse times.** FAT keeps the write time in steps of 2 seconds. An edit of the same size in the step that the pass read loads with the next change of the file.
- **It has no parser.** `TextDocumentParser` of elt reads plain text, such as `.md` and `.txt`, and `OfficeDocumentParser` reads PDF and Office files. For a folder with both, declare one dataset for each ([Read plain text](../../../elt/README.md#read-plain-text)).
- **It does not read the change journal of the system.** The journal lost changes with no error ([ADR 0001](./docs/adr/0001-each-pass-lists-the-whole-folder-and-an-event-only-starts-a-pass.md)).
- **It does not suit a whole home folder that changes all the time.** A pass with no change took about 2 s for 53,000 files and 6.5 s for 300,000 (Linux, local disk, warm cache, a busy machine, 2026-12-23). A prototype with fewer checks took about 20 s for 813,000.
- **It does not remove the rows of a folder that you take out of `directories`.** They stay until you clear the copy, as for each partition of elt.
- **It does not download from iCloud.** A file whose bytes are not on this Mac gives its row and no file ([ADR 0006](./docs/adr/0006-an-icloud-file-that-is-not-on-this-mac-gives-its-row-and-no-file.md)).
- **It does not run on Windows.**

## The same concepts in other systems

| Concept                                       | Other systems                                                                                 |
| --------------------------------------------- | --------------------------------------------------------------------------------------------- |
| A row for each file, and the file by transfer | Airbyte's file-based sources with file transfer; dlt's `filesystem` source gives a `FileItem` |
| `globs`                                       | `globs` of a stream of Airbyte's file-based CDK, with the same default                        |
| Deletions                                     | None in Airbyte's file-based sources or dlt's `filesystem`. Syncthing and rsync delete        |
| A full scan, with events as a hint            | Syncthing: a scan 10 s after an event, and every hour                                         |
| `ctime` in the comparison                     | restic and git                                                                                |

## API

```ts
class DirectorySource extends Source {
  constructor(options: {
    directories: readonly string[];
    globs?: readonly string[];
    exclude?: readonly string[];
  });
  readonly files: Stream;
  readonly originals: FileStorage;
}

class DirectoryUnavailableError extends Error {
  readonly directory: string;
}

class UnreadEntriesError extends Error {
  readonly directory: string;
  readonly paths: readonly string[];
}
```

## Documentation

- [ADR 0001](./docs/adr/0001-each-pass-lists-the-whole-folder-and-an-event-only-starts-a-pass.md): each pass lists the whole folder, and an event only starts a pass.
- [ADR 0002](./docs/adr/0002-a-row-is-deleted-only-when-the-folder-that-held-its-file-was-read.md): a row is deleted only when the folder that held its file was read.
- [ADR 0003](./docs/adr/0003-an-empty-folder-in-the-place-of-the-last-one-fails-its-partition.md): an empty folder in the place of the last one fails its partition.
- [ADR 0004](./docs/adr/0004-each-folder-is-a-partition-and-a-file-is-keyed-by-its-path.md): each folder is a partition, and a file is keyed by its path.
- [ADR 0005](./docs/adr/0005-a-ref-to-an-original-names-the-state-of-the-file.md): a ref to an original names the state of the file.
- [ADR 0006](./docs/adr/0006-an-icloud-file-that-is-not-on-this-mac-gives-its-row-and-no-file.md): an iCloud file that is not on this Mac gives its row and no file.
- [Code copied between packages](./docs/copied-code.md).
