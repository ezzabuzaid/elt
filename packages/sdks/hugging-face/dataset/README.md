# @eltjs/sdk-hugging-face-dataset

A Hugging Face dataset is on this disk, and your program wants its rows. For that it needs to know which files belong to the dataset, and to which table (a config) and which part of it (a split) each file belongs. This package answers that. It gives the files of each split of each config, the commit that they are of, and a gauge that says when one of them changed.

The package knows where `hf download` puts a dataset and what its files mean. It uses no network, it opens no data file, and it knows nothing of elt. A caller often deletes the rows of a file that is no longer in the dataset. So when a file that you select is missing, or when nothing says which files there are, the answer is an error, and not a shorter list. The rules that turn the card (the YAML at the top of `README.md`) into configs are those of [`@zukhruf/hugging-face`](https://github.com/JanuaryLabs/zukhruf/tree/main/packages/hugging-face#readme).

The words in these documents have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md).

## Use it

```sh
npm install @eltjs/sdk-hugging-face-dataset
```

The package has ES modules only. This repository runs it on Node.js 26.

This command puts one commit of the public dataset [mbpp](https://huggingface.co/datasets/google-research-datasets/mbpp) into the hub cache:

```sh
hf download google-research-datasets/mbpp --repo-type dataset --revision 4bb6404fdc6cacfda99d4ac4205087b89d32030c
```

`read` finds it there, and `select` gives the files of each config:

```ts title="list-splits.ts"
import { homedir } from 'node:os';
import { join } from 'node:path';

import { CachedDataset } from '@eltjs/sdk-hugging-face-dataset';

const mbpp = new CachedDataset({
  cache: join(homedir(), '.cache/huggingface/hub'),
  repository: 'google-research-datasets/mbpp',
  revision: '4bb6404fdc6cacfda99d4ac4205087b89d32030c',
});
const revision = await mbpp.read();

console.log('commit', revision.listing.commit);
for (const { name, files } of revision.select()) {
  console.log(name);
  for (const { path, partition } of files)
    console.log(' ', partition.split, path);
}
```

Output, after a download with `hf` 2.7.0:

```
commit 4bb6404fdc6cacfda99d4ac4205087b89d32030c
full
  train full/train-00000-of-00001.parquet
  test full/test-00000-of-00001.parquet
  validation full/validation-00000-of-00001.parquet
  prompt full/prompt-00000-of-00001.parquet
sanitized
  train sanitized/train-00000-of-00001.parquet
  test sanitized/test-00000-of-00001.parquet
  validation sanitized/validation-00000-of-00001.parquet
  prompt sanitized/prompt-00000-of-00001.parquet
```

`path` is relative to `revision.listing.root`. To read the rows, give the `root` and the `files` of a config to the `ParquetFolder` of [@eltjs/sdk-parquet-files](../../parquet/files/README.md#name-the-files-with-a-manifest), as [a program below](#read-what-datasets-says-of-the-columns) does.

## Say where the dataset is

There are two classes, one for each location. A `DatasetFolder` has two forms, and the package finds out at each call which one it is:

| Form              | Class                                                | What puts it there                                | Which files it has                                                                                           | `commit` of its listing                                                                                                                                                               |
| ----------------- | ---------------------------------------------------- | ------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Cached dataset    | `new CachedDataset({ cache, repository, revision })` | `hf download`, into the hub cache                 | Those of the listing file that `hf` wrote for the commit                                                     | The commit that `revision` leads to                                                                                                                                                   |
| Downloaded folder | `new DatasetFolder(root)`                            | `hf download --local-dir`                         | The same. A file on the disk that this listing file does not name is no part of the dataset                  | The commit of the newest record ([ADR 0002](./docs/adr/0002-the-commit-of-a-local-dir-folder-is-the-commit-of-its-newest-record.md)). With no record, that of the newest listing file |
| Written folder    | `new DatasetFolder(root)`                            | A program, such as one that makes its own dataset | Each file that a scan of the folder finds, also through links. It leaves out `.git` and `.cache/huggingface` | `undefined`                                                                                                                                                                           |

- `cache` and `root` are absolute paths with no `..` part. `cache` is the folder `hub`, and not the folder `.cache/huggingface` above it. The package reads no environment variable, so give the path when `HF_HUB_CACHE` moves the cache.
- `repository` is `<owner>/<name>`.
- `revision` is a branch, a tag, or a commit of 40 digits. Each call resolves a branch or a tag again, from the ref on this disk ([src/cached-dataset.test.ts](./src/cached-dataset.test.ts)). It asks no server, so `hf download` has to bring a new commit.
- The sign of a downloaded folder is a `download` or a `trees` in its `.cache/huggingface`. An `upload` alone there does not make it one ([src/local-downloads.ts](./src/local-downloads.ts)).
- The listing file is the manifest of the commit, and not the folder, because in the hub cache `hf` moves the ref before it brings the files. [ADR 0001](./docs/adr/0001-the-listing-of-the-commit-is-the-manifest-and-a-commit-with-no-listing-is-unavailable.md) has the reasons.

**`revision` has no default**, although `hf` and `datasets` take `main`. With a branch, the author can change the dataset, and the next download then drops a file. A caller that follows the listing deletes the rows of that file. A commit never has other files, so it cannot delete a row in such a caller. The caller has to say which of the two it wants. The elt session that designed the package chose this (#10078).

## List the files

`list` says which files the dataset has now, and reads no card:

```ts title="list-files.ts"
import { homedir } from 'node:os';
import { join, relative } from 'node:path';

import { CachedDataset } from '@eltjs/sdk-hugging-face-dataset';

const listing = await new CachedDataset({
  cache: join(homedir(), '.cache/huggingface/hub'),
  repository: 'google-research-datasets/mbpp',
  revision: '4bb6404fdc6cacfda99d4ac4205087b89d32030c',
}).list();

console.log(listing.paths);
console.log('missing', listing.missing);
for (const { location } of listing.locate(['README.md']))
  console.log(relative(listing.root, location));
```

Output:

```
[
  '.gitattributes',
  'README.md',
  'full/prompt-00000-of-00001.parquet',
  'full/test-00000-of-00001.parquet',
  'full/train-00000-of-00001.parquet',
  'full/validation-00000-of-00001.parquet',
  'sanitized/prompt-00000-of-00001.parquet',
  'sanitized/test-00000-of-00001.parquet',
  'sanitized/train-00000-of-00001.parquet',
  'sanitized/validation-00000-of-00001.parquet'
]
missing []
README.md
```

- `paths` has every file of the dataset, sorted, and not only the data files. For a cached dataset and a downloaded folder it also has the files that are not on the disk yet.
- `missing` has those of the `paths` that the disk does not have at this commit. In a downloaded folder, that is also a file whose record is of another commit, although older bytes can be there ([src/dataset-folder.test.ts](./src/dataset-folder.test.ts)). It is always empty for a written folder. `list` does not fail for a missing file.
- `locate` gives the absolute path of each file that you name. It throws an `IncompleteDatasetError` when one of them is missing. It does not check that a path is in the listing, so take the paths from `paths` or from a config.

## Read the configs

`read` lists the files and reads the card. Its `configs` say which files each split has. The next program writes a folder with a card. The `.parquet` files are empty, since this package opens none:

```ts title="write-searches.ts"
import { mkdir, writeFile } from 'node:fs/promises';

const card = `---
configs:
  - config_name: corpus
    data_files: corpus.parquet
  - config_name: queries
    data_files:
      - split: dev
        path: queries/dev.parquet
      - split: all
        path: queries/*.parquet
  - config_name: scores
    data_files: scores/*.parquet
---
# Searches
`;

await mkdir('searches/queries', { recursive: true });
await writeFile('searches/README.md', card);
for (const path of ['corpus', 'old', 'queries/dev', 'queries/test'])
  await writeFile(`searches/${path}.parquet`, '');
```

This program reads it:

```ts title="read-configs.ts"
import { resolve } from 'node:path';

import {
  ConfigSelection,
  DatasetFolder,
  RefusedDatasetError,
} from '@eltjs/sdk-hugging-face-dataset';

const root = resolve('searches');
const revision = await new DatasetFolder(root).read();

for (const config of revision.configs)
  if (config.kind === 'resolved') console.log(config.name, config.files);
  else console.log(config.name, config.problems);
console.log('undeclared', revision.undeclared);

const wanted = new ConfigSelection(['corpus', 'queries']);
console.log(revision.select(wanted).map(({ name }) => name));

try {
  revision.select();
} catch (error) {
  if (!(error instanceof RefusedDatasetError)) throw error;
  console.log(error.problem.kind);
  console.log(error.message.replace(root, 'searches'));
}
```

Output:

```
corpus [ { path: 'corpus.parquet', partition: { split: 'train' } } ]
queries [
  { path: 'queries/dev.parquet', partition: { split: 'dev' } },
  { path: 'queries/dev.parquet', partition: { split: 'all' } },
  { path: 'queries/test.parquet', partition: { split: 'all' } }
]
scores [
  {
    kind: 'unmatched-pattern',
    config: 'scores',
    split: 'train',
    pattern: 'scores/*.parquet',
    message: 'the split "train" of the config "scores" names "scores/*.parquet", which matches no data file'
  }
]
undeclared [ 'old.parquet' ]
[ 'corpus', 'queries' ]
unmatched-pattern
The dataset in the folder "searches" is refused: README.md: the split "train" of the config "scores" names "scores/*.parquet", which matches no data file. Leave the config out, or correct the dataset
```

- `configs` has every config, in the order of the card. A dataset whose card has none has the one config `default`. A config is `resolved`, with its files, or `refused`, with each of its problems.
- The files of a config are there split after split. A file of two splits is there once for each of them, as `queries/dev.parquet` is. A file that two patterns of one split match is there once ([src/dataset-revision.ts](./src/dataset-revision.ts)).
- `files` of a config also has files that are missing. Only `select` checks that they are on the disk.
- `configsFile` is the name of the file that has the configs: `.huggingface.yaml` when that file has the key `configs`, and else `README.md`, also in a dataset with no card. The `message` of a problem does not name it.
- `readme` and `standaloneYaml` have the texts of `README.md` and `.huggingface.yaml`, or `undefined`.

**`select` takes the configs that you want**, or every config with no argument. It looks only at those, so a refused config stops only a selection that has it. So does a config with a missing file ([src/cached-dataset.test.ts](./src/cached-dataset.test.ts)). It throws a `RefusedDatasetError` for a selected config that is refused or is not there, with the first of its problems. When no selected config is refused, it throws an `IncompleteDatasetError` that names the missing files of the selected configs.

**`undeclared` has files that no resolved config has.** Read it to learn which rows you do not get:

- A data file that the card gives to no config, as `old.parquet` above.
- A file that is left over when the package looks for the splits by the names of the files, because the config has no `data_files`. A left-over Parquet file also refuses that config. A left-over file of another format refuses nothing ([ADR 0003](./docs/adr/0003-a-left-over-parquet-file-refuses-a-config-with-no-data-files-and-a-left-over-file-of-another-format-is-only-reported.md)).
- A data file of another format beside the Parquet files of one split, as `stats.json` beside `a.parquet`. This is so only in a dataset with no configs in its card, and only when `datasets` reads the Parquet files alone too ([what the package does not do](#what-the-package-does-not-do)).
- A Parquet file that the rules of `@zukhruf/hugging-face` pass over by its name: a hidden one, one in a folder that starts with `__`, or one with capitals in its suffix. In a dataset with no card, such a file also refuses the one config `default`. [ADR 0003](./docs/adr/0003-a-left-over-parquet-file-refuses-a-config-with-no-data-files-and-a-left-over-file-of-another-format-is-only-reported.md) says which configs of a card it refuses.

The list is not complete. The files of a config that is refused as `not-parquet`, `mixed-formats` or `missing-shard` are in that config, and not in `undeclared`.

## Tell a deleted file from one that is away with its disk

This is about a written folder. No listing file says which files it has, so a file that a scan does not find can be deleted, or its disk can be away. For this form, `list` gives a `WrittenListing`. It has the `identity` of the root, and in `attachedFolders` each folder below it that can go away alone, also one with no file now:

```ts title="find-away.ts"
import { mkdir, rename, symlink, writeFile } from 'node:fs/promises';
import { resolve } from 'node:path';

import { DatasetFolder, WrittenListing } from '@eltjs/sdk-hugging-face-dataset';

// `disk` stands for the place where a disk is mounted.
await mkdir('disk');
await writeFile('disk/train.parquet', '');
await mkdir('shop');
await symlink('../disk', 'shop/data');

const folder = new DatasetFolder(resolve('shop'));
async function scan(): Promise<WrittenListing> {
  const listing = await folder.list();
  if (!(listing instanceof WrittenListing)) throw new Error('hf filled it');
  return listing;
}

const last = await scan();
// The disk goes away, and an empty folder is in its place.
await rename('disk', 'disk-away');
await mkdir('disk');
const now = await scan();

console.log(last.paths, now.paths);
console.log('root: the same folder?', now.identity === last.identity);
for (const [path, { by, identity }] of last.attachedFolders)
  console.log(
    `${path}, by a ${by}: the same folder?`,
    now.attachedFolders.get(path)?.identity === identity,
  );
```

Output:

```
[ 'data/train.parquet' ] []
root: the same folder? true
data, by a link: the same folder? false
```

- When another folder is at the root or at an attached folder, its files can be away, so keep their rows. The package gives the two listings what they need for this check, and does not decide. The [table of @eltjs/sdk-parquet-files](../../parquet/files/README.md#tell-deleted-files-from-a-disk-that-is-away) says what to do in each case.
- `read` gives the same `WrittenListing` as `listing` of the revision.
- A root that is not there, or a link that leads to nothing, is a `DatasetUnavailableError`, and gives no listing to compare.
- A cached dataset and a downloaded folder do not need this check. Their listing file names every file, so a file that is away is `missing`, and one that is not in `paths` is not in that commit.
- The source package gives these folders to its base, which refuses a pass when files can be away ([ADR 0001 of source-parquet-files](../../../sources/parquet/files/docs/adr/0001-a-table-says-whether-its-list-is-a-manifest-or-a-scan-and-the-base-guards-every-scan.md)).

## Watch the dataset for changes

`HuggingFaceDatasetVersion` is a gauge for the `ChangeWatcher` of [@zukhruf/async](https://www.npmjs.com/package/@zukhruf/async) (`npm install @zukhruf/async`). Its value, the version, has the commit, the missing files and the stamp of each file. To read it, the package lists the dataset and opens no data file:

```ts title="watch-searches.ts"
import { rename, writeFile } from 'node:fs/promises';
import { resolve } from 'node:path';

import { ChangeWatcher } from '@zukhruf/async';

import {
  DatasetFolder,
  HuggingFaceDatasetVersion,
} from '@eltjs/sdk-hugging-face-dataset';

const version = new HuggingFaceDatasetVersion(
  new DatasetFolder(resolve('searches')),
);
const checks = new ChangeWatcher([version], {
  interval: 1_000,
  timeout: 60_000,
  clock: globalThis,
}).watch(AbortSignal.timeout(60_000));

const steps = [
  ['the first check', async () => {}],
  ['nothing happened', async () => {}],
  ['a file was added', () => writeFile('searches/new.parquet', '')],
  ['the folder went away', () => rename('searches', 'searches-away')],
  ['it is still away', async () => {}],
  ['the folder is back', () => rename('searches-away', 'searches')],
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

- The version of a dataset that is unavailable is `undefined`, and the check does not fail. So the version changes when the dataset goes away, and again when it is back. `list` then says why it is away.
- An incomplete dataset has a version. During a download into the hub cache, the version of a branch changes when the ref moves, and with each file that comes ([src/cached-dataset.test.ts](./src/cached-dataset.test.ts)).
- The version of a commit stays when a branch moves ([src/cached-dataset.test.ts](./src/cached-dataset.test.ts)).
- The version covers every file of the listing, also one that no config has. It does not say whether a config is refused.

## Read what `datasets` says of the columns

When `datasets` writes a Parquet file, it puts a description of the columns in the footer, under the key `huggingface`. `parseDatasetFeatures` reads it from the key-value metadata that a Parquet reader gives. This program takes that from `@eltjs/sdk-parquet-files`, and then gives a text of its own:

```ts title="read-features.ts"
import { homedir } from 'node:os';
import { join } from 'node:path';

import {
  CachedDataset,
  ConfigSelection,
  parseDatasetFeatures,
} from '@eltjs/sdk-hugging-face-dataset';
import { ParquetFolder } from '@eltjs/sdk-parquet-files';

const revision = await new CachedDataset({
  cache: join(homedir(), '.cache/huggingface/hub'),
  repository: 'google-research-datasets/mbpp',
  revision: '4bb6404fdc6cacfda99d4ac4205087b89d32030c',
}).read();

for (const { files } of revision.select(new ConfigSelection(['sanitized']))) {
  const folder = new ParquetFolder({ root: revision.listing.root, files });
  const { byFile } = await (await folder.list()).columns();
  for (const [id, { keyValueMetadata }] of byFile) {
    const features = parseDatasetFeatures(keyValueMetadata);
    if (features.kind !== 'described') continue;
    console.log(id, features.columns.get('test_list'));
  }
}

const text = `{"info": {"features": {
  "side": {"_type": "ClassLabel", "names": ["dev", "test"]}
}}}`;
console.dir(parseDatasetFeatures([{ key: 'huggingface', value: text }]), {
  depth: null,
});
```

Output:

```
sanitized/train-00000-of-00001.parquet:["split","train"] { kind: 'list', item: { kind: 'other', type: 'Value' } }
sanitized/test-00000-of-00001.parquet:["split","test"] { kind: 'list', item: { kind: 'other', type: 'Value' } }
sanitized/validation-00000-of-00001.parquet:["split","validation"] { kind: 'list', item: { kind: 'other', type: 'Value' } }
sanitized/prompt-00000-of-00001.parquet:["split","prompt"] { kind: 'list', item: { kind: 'other', type: 'Value' } }
{
  kind: 'described',
  columns: Map(1) {
    'side' => { kind: 'class-label', names: [ 'dev', 'test' ] }
  }
}
```

| `kind` of the result | Meaning                                                                                      |
| -------------------- | -------------------------------------------------------------------------------------------- |
| `described`          | `columns` has a `DatasetFeature` for each column that `datasets` describes                   |
| `absent`             | The footer has no text under that key: another program wrote the file                        |
| `unreadable`         | The text is no JSON or has another shape. `reason` says what is wrong, and nothing is thrown |

A feature that the package does not know is `other`, with its name in `datasets`, and the other columns stay as they are ([src/dataset-features.test.ts](./src/dataset-features.test.ts)). The features only describe. The file itself gives the types of its columns.

## Errors

| Error                     | When                                                                                                                                                                                                                                                                                                                                              |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `RefusedDatasetError`     | At `read`: the card breaks a rule of its format. At `select`: a selected config is refused, or is not there. `select` throws it before it looks for missing files, so files of that config can be missing too. Another read of the same files gives the same error. It has the `problem`, with its `kind`, and the `dataset` as you asked for it. |
| `IncompleteDatasetError`  | At `select` and `locate`: a wanted file is missing. At `read`: `README.md` or `.huggingface.yaml` is missing, or changed during the read. A later try can succeed, so delete nothing. `files` has every such file, and the message has the first three.                                                                                           |
| `DatasetUnavailableError` | At `list` and `read`: nothing says which files the dataset has, so delete nothing. The dataset or its disk is away, the commit has no listing file, or the system does not let this process read it.                                                                                                                                              |
| `TypeError`               | At `new CachedDataset`, `new DatasetFolder` and `new ConfigSelection`: an argument is wrong. Correct the code.                                                                                                                                                                                                                                    |

Other errors of the file system, and the reason of an aborted `signal`, pass through unchanged. This program tells the three classes apart. Its folder is first away, then has one of two shards, and then both:

```ts title="handle-errors.ts"
import { mkdir, writeFile } from 'node:fs/promises';
import { resolve } from 'node:path';

import {
  DatasetFolder,
  DatasetUnavailableError,
  IncompleteDatasetError,
  RefusedDatasetError,
} from '@eltjs/sdk-hugging-face-dataset';

const root = resolve('labels');
async function check() {
  try {
    const revision = await new DatasetFolder(root).read();
    for (const { name, files } of revision.select())
      console.log(name, files.length);
  } catch (error) {
    if (error instanceof RefusedDatasetError)
      console.log('refused:', error.problem.kind);
    else if (error instanceof IncompleteDatasetError)
      console.log('try again later:', error.files);
    else if (error instanceof DatasetUnavailableError)
      console.log('delete nothing:', error.message.replace(root, 'labels'));
    else throw error;
  }
}

await check();
// A program writes the first of two shards, and then the second one.
await mkdir(root);
await writeFile('labels/train-00000-of-00002.parquet', '');
await check();
await writeFile('labels/train-00001-of-00002.parquet', '');
await check();
```

Output:

```
delete nothing: The dataset is unavailable: ENOENT: no such file or directory, realpath 'labels'. Bring the folder or its disk back, or correct the path
refused: missing-shard
default 2
```

In the messages of the next tables, the path of the folder above `searches` and `hub` is left out, and `A` and `B` stand for the 40 digits of two commits. The rest is as printed.

### A refused dataset

All these messages are of a folder. For a cached dataset, the message names the repository and the revision in place of the folder. The first seven kinds of a config are [problems of `@zukhruf/hugging-face`](https://github.com/JanuaryLabs/zukhruf/tree/main/packages/hugging-face#errors), and this package adds `not-parquet`, `mixed-formats` and `missing-shard`. The message of a kind of `@zukhruf/hugging-face` is the `message` of its problem after the name of the file that has the configs, `README.md` or `.huggingface.yaml`. For a Parquet file that is passed over by its name, the `unplaced-files` problem and its message are of this package. For these ten kinds, you can also leave the config out of the selection.

| `problem.kind`         | Message                                                                                                                                                                                                                                                                                          | What repairs it                                                                                                                    |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------- |
| `unmatched-pattern`    | `The dataset in the folder "searches" is refused: README.md: the split "train" of the config "all" names "b.parquet", which matches no data file. Leave the config out, or correct the dataset`                                                                                                  | Correct the path or the glob in the card, or bring the file.                                                                       |
| `unsupported-pattern`  | `The dataset in the folder "searches" is refused: README.md: the split "train" of the config "all" names the glob "[!b]*.parquet", which holds [^x], [!x], [[:class:]], a backslash or a ** inside a part, and is not supported. Leave the config out, or correct the dataset`                   | Write the glob another way, or name the files.                                                                                     |
| `unsupported-data-dir` | `The dataset in the folder "searches" is refused: README.md: the config "all" has the data_dir "[!b]*", which holds [^x], [!x], [[:class:]], a backslash or a ** inside a part, and is not supported. Leave the config out, or correct the dataset`                                              | Write the `data_dir` another way, or name the folder.                                                                              |
| `unplaced-files`       | `The dataset in the folder "searches" is refused: README.md: the config "default" names no data_files, and the search of datasets leaves out "extra.parquet". Leave the config out, or correct the dataset`                                                                                      | Give the config its `data_files` in the card, so that the author says which files it has.                                          |
| `unsupported-files`    | `The dataset in the folder "searches" is refused: README.md: the config "default" names no data_files, and the search of datasets finds logs or agent tasks, which are no tables: "logs/run.eval". Leave the config out, or correct the dataset`                                                 | None, when the dataset holds logs or agent tasks. Else name the data files in the card.                                            |
| `refused-split-name`   | `The dataset in the folder "searches" is refused: README.md: the config "default" names no data_files, and the name of "data/dev-search-00000-of-00001.parquet" gives the split "dev-search", which datasets does not take as the name of a split. Leave the config out, or correct the dataset` | Rename the file with no dash in the split, or name the split in the card.                                                          |
| `no-data-files`        | `The dataset in the folder "searches" is refused: README.md: the config "default" names no data_files, and the search of datasets finds no data file. Leave the config out, or correct the dataset`                                                                                              | Bring the data files, or correct the path.                                                                                         |
| `not-parquet`          | `The dataset in the folder "searches" is refused: its config "default" has files that are no Parquet: "stats.json". Leave the config out, or correct the dataset`                                                                                                                                | Write the file as Parquet, or name only the Parquet files in the `data_files` of the card.                                         |
| `mixed-formats`        | ``The dataset in the folder "searches" is refused: its config "default" has no data_files, and `datasets` reads a split by its most common suffix, which is not `.parquet` in the split "train" with "b.csv", "c.csv". Leave the config out, or correct the dataset``                            | Only in a dataset with no configs in its card. Name the Parquet files in the `data_files` of a card, or move the other files away. |
| `missing-shard`        | `The dataset in the folder "searches" is refused: its config "default" has "train-00000-of-00003.parquet" in the split "train", and not the shards "00001" of that set. Leave the config out, or correct the dataset`                                                                            | Only in a written folder. Wait for the program that writes it, or bring the shard.                                                 |
| `refused-card`         | `The dataset in the folder "searches" is refused: its author has to correct the card. README.md: the config "all" is declared twice`                                                                                                                                                             | Correct the card. No selection helps, since `read` gives no configs. The `cause` is the `RefusedCardError`.                        |
| `unknown-config`       | `The dataset in the folder "searches" is refused: it has no config "main". Its configs are "all"`                                                                                                                                                                                                | Select one of the configs that the message names.                                                                                  |

### An incomplete dataset

| Case                                                                               | Message                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | What repairs it                                                                                                                                                                |
| ---------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Cached dataset                                                                     | `` The dataset is not whole on this disk. Not downloaded yet, or changed during the read: "test.parquet". Wait for the download to end, or run `hf download owner/searches --repo-type dataset --revision 'main' --cache-dir 'hub'` ``                                                                                                                                                                                                                                                                                                                                                          | Wait, or run the command.                                                                                                                                                      |
| Downloaded folder with a record                                                    | `` The dataset is not whole on this disk. Not downloaded yet, or changed during the read: "test.parquet". In the command that you run, put the name of the dataset in place of OWNER/NAME. Wait for the download to end, or run `hf download OWNER/NAME --repo-type dataset --local-dir 'searches' --revision A`. The newest record in "searches/.cache/huggingface/download" is of the commit A. To go back to another commit, put it in place of COMMIT: run the command with `--revision COMMIT --force-download` instead, or delete the records of A and run it with `--revision COMMIT` `` | Wait, or run the command with the name of the dataset. The commit in it is that of the newest record. For another commit, see [the way back](#the-way-back-to-another-commit). |
| Downloaded folder with one listing file and no record: a download has only started | `` The dataset is not whole on this disk. Not downloaded yet, or changed during the read: "train.parquet". In the command that you run, put the name of the dataset in place of OWNER/NAME. Wait for the download to end, or run `hf download OWNER/NAME --repo-type dataset --local-dir 'searches' --revision A` ``                                                                                                                                                                                                                                                                            | The same.                                                                                                                                                                      |
| Downloaded folder with two or more listing files and no record                     | `` The dataset is not whole on this disk. The folder has the listings of the commits A, B, and no record that a file of any of them is there yet. Not downloaded yet of A, whose listing is the newest: "train.parquet". In the command that you run, put the name of the dataset in place of OWNER/NAME. Wait for the download to end, or run the command of the commit that you want: `hf download OWNER/NAME --repo-type dataset --local-dir 'searches' --revision A` or `hf download OWNER/NAME --repo-type dataset --local-dir 'searches' --revision B` ``                                 | Run the command of the commit that you want. Nothing in the folder says which one the last download was of.                                                                    |
| Written folder whose card changed during `read`                                    | `The dataset in the folder "searches" changed during the read: "README.md". Wait for the program that writes it to end, or bring back a file that is gone`                                                                                                                                                                                                                                                                                                                                                                                                                                      | Read again when the program has ended.                                                                                                                                         |

The command has `OWNER/NAME` because `hf` writes the name of the dataset in no file of a downloaded folder ([ADR 0004](./docs/adr/0004-the-repair-command-of-a-local-dir-folder-has-a-placeholder-since-nothing-that-hf-writes-there-names-the-dataset.md)).

### An unavailable dataset

| Case                                                                                                                                                                                                                                                                                                                                                                                                                                | Message                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | What repairs it                                                                                       |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| Cached dataset: the cache, the repository or the ref is not there                                                                                                                                                                                                                                                                                                                                                                   | ``The dataset is unavailable: ENOENT: no such file or directory, open 'hub/datasets--owner--searches/refs/main'. Download it with `hf download owner/searches --repo-type dataset --revision 'main' --cache-dir 'hub'`, or correct the path``                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | Run the command, or correct `cache`, `repository` or `revision`.                                      |
| Cached dataset: the ref has no commit                                                                                                                                                                                                                                                                                                                                                                                               | ``The dataset is unavailable: the ref "hub/datasets--owner--searches/refs/main" has no commit. Download it with `hf download owner/searches --repo-type dataset --revision 'main' --cache-dir 'hub'`, or correct the path``                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | Run the command.                                                                                      |
| Cached dataset: the commit has no listing file, such as after a download of one file by its name. A `revision` that is a commit also gives this message when the whole cache is away                                                                                                                                                                                                                                                | ``The dataset is unavailable: nothing says which files the commit A has: there is no listing "hub/datasets--owner--searches/trees/A.json". `hf` writes it when it downloads the whole dataset, and not for one file by its name. Download it with `hf download owner/searches --repo-type dataset --revision 'main' --cache-dir 'hub'`, or correct the path``                                                                                                                                                                                                                                                                                                                                                          | Run the command, which has no file name and so writes the listing file.                               |
| Cached dataset or downloaded folder: the listing file is broken. The message here is of a cached dataset, and that of a downloaded folder has the command with `OWNER/NAME`                                                                                                                                                                                                                                                         | ``The dataset is unavailable: the listing "hub/datasets--owner--searches/trees/A.json" is broken, or a newer `hf` wrote it in a format that this package does not know. Download it with `hf download owner/searches --repo-type dataset --revision 'main' --cache-dir 'hub'`, or correct the path``                                                                                                                                                                                                                                                                                                                                                                                                                   | Run the command. When a newer `hf` wrote the listing file, this package has to learn its format.      |
| Downloaded folder: the commit of the newest record has no listing file, such as after a download of one file by its name                                                                                                                                                                                                                                                                                                            | `` The dataset is unavailable: nothing says which files the commit A has: there is no listing "searches/.cache/huggingface/trees/A.json". `hf` writes it when it downloads the whole dataset, and not for one file by its name. In the command that you run, put the name of the dataset in place of OWNER/NAME. Download it with `hf download OWNER/NAME --repo-type dataset --local-dir 'searches' --revision A`, or correct the path. The newest record in "searches/.cache/huggingface/download" is of the commit A. To go back to another commit, put it in place of COMMIT: run the command with `--revision COMMIT --force-download` instead, or delete the records of A and run it with `--revision COMMIT` `` | Run the command with the name of the dataset, or see [the way back](#the-way-back-to-another-commit). |
| Downloaded folder: no record, and the newest of two or more listing files is broken                                                                                                                                                                                                                                                                                                                                                 | ``The dataset is unavailable: the listing "searches/.cache/huggingface/trees/A.json" is broken, or a newer `hf` wrote it in a format that this package does not know. In the command that you run, put the name of the dataset in place of OWNER/NAME. Download the commit that you want with `hf download OWNER/NAME --repo-type dataset --local-dir 'searches' --revision A` or `hf download OWNER/NAME --repo-type dataset --local-dir 'searches' --revision B`, or correct the path``                                                                                                                                                                                                                              | Run the command of the commit that you want.                                                          |
| A folder with a `download` or a `trees`, but no record and no listing file                                                                                                                                                                                                                                                                                                                                                          | `` The dataset is unavailable: "searches/.cache/huggingface" has no listing, and no record of a downloaded file. Delete that folder when a program wrote the dataset, or download the dataset. In the command that you run, put the name of the dataset in place of OWNER/NAME: `hf download OWNER/NAME --repo-type dataset --local-dir 'searches'` ``                                                                                                                                                                                                                                                                                                                                                                 | Delete `.cache/huggingface` when a program wrote the dataset. Else run the command.                   |
| The folder is not there                                                                                                                                                                                                                                                                                                                                                                                                             | `The dataset is unavailable: ENOENT: no such file or directory, realpath 'searches'. Bring the folder or its disk back, or correct the path`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | Bring the folder or its disk back.                                                                    |
| Written folder: a link in it leads to nothing                                                                                                                                                                                                                                                                                                                                                                                       | `The dataset is unavailable: The folder of Parquet files at "searches" is unavailable: the link "more" in it leads to nothing. Bring the folder or its disk back, or correct the path`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 | Bring back what the link leads to, or delete the link.                                                |
| The folder is a link that leads into a snapshot of a hub cache                                                                                                                                                                                                                                                                                                                                                                      | `` The dataset is unavailable: the folder "searches" leads to "hub/datasets--owner--searches/snapshots/A", a snapshot of a hub cache. Read it with `new CachedDataset({ cache, repository, revision })` ``                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | Use `CachedDataset`.                                                                                  |
| Any form: the system refuses a folder or a file. The message here is of a written folder, for a folder below its root. For a cached dataset, a downloaded folder or a card, the message has no `The folder of Parquet files at "searches" is unavailable: `. For example, a downloaded folder prints `The dataset is unavailable: EACCES: permission denied, scandir 'searches/.cache/huggingface/trees'. Let this process read it` | `The dataset is unavailable: The folder of Parquet files at "searches" is unavailable: EACCES: permission denied, scandir 'searches/queries'. Let this process read it`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Give this process the permission.                                                                     |

### A wrong argument

Each of these is a `TypeError` of a constructor:

| Argument                                                                       | Message                                                                                                                                                      |
| ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| A `repository` with no owner                                                   | `The repository "mbpp" is not "<owner>/<name>", such as "google-research-datasets/mbpp"`                                                                     |
| A `revision` that is empty or has an empty, `.` or `..` part                   | `The revision "" is not a branch, a tag or a commit, such as "main"`                                                                                         |
| A `cache` or a folder that is relative or has a `..` part. `~` is not expanded | `The path "searches" is not an absolute path with no ".." part`                                                                                              |
| A folder inside a snapshot of a hub cache                                      | `` The folder "hub/datasets--owner--searches/snapshots/A" is a snapshot of a hub cache: read it with `new CachedDataset({ cache, repository, revision })` `` |
| A `ConfigSelection` of an empty list                                           | `The selection of configs is empty: name one, or leave the names out for every config`                                                                       |

### The way back to another commit

This is about a downloaded folder. It has all of the commit `A`, and then somebody brings one file of the commit `B`. The newest record is now of `B`, so the package reads the folder as `B`. To go back to `A`, do one of these:

- Run `hf download OWNER/NAME --repo-type dataset --local-dir <folder> --revision A --force-download`.
- Delete the records of `B` in `.cache/huggingface/download`, and run the command with `--revision A`.

**`hf download --revision A` alone can change nothing.** Without `--force-download`, `hf` leaves a file alone when it is on the disk, has a record of the asked commit, and was not changed after that record ([`file_download.py`, lines 1362 to 1367](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/file_download.py#L1362-L1367), and [`_local_folder.py`, lines 336 to 346](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_local_folder.py#L336-L346)). It then writes no record. When `A` does not have the file that came from `B`, this can be so for every file of `A`, and the record of `B` stays the newest. When `A` has the file too, its record became one of `B`. `hf` then writes a record of `A` for it, and brings the bytes of `A` when they are different. So `A` is the newest.

A run with `hf` 2.7.0 on 2026-12-25 gave these results. `A` is the commit `4bb6404f` of mbpp, and `B` is `5a8a3b63`:

| File that came from `B` | Command                            | The package then                                                           |
| ----------------------- | ---------------------------------- | -------------------------------------------------------------------------- |
| `mbpp.py`, only in `B`  | `--revision A`                     | `DatasetUnavailableError`: the records are the same, and `B` is the newest |
| `mbpp.py`, only in `B`  | `--revision A --force-download`    | reads `A`, with no file missing                                            |
| `mbpp.py`, only in `B`  | its record deleted, `--revision A` | reads `A`, with no file missing                                            |
| `README.md`, in both    | `--revision A`                     | reads `A`, with no file missing                                            |

## What the package does not do

- **It does not download.** An error has the `hf download` command to run, when a command can repair the dataset.
- **It does not read rows.** Give the files to a Parquet reader, such as [@eltjs/sdk-parquet-files](../../parquet/files/README.md).
- **It does not take a config of a card with a file that is no Parquet.** Without `data_files`, this is so also when nobody meant that file as data: `stats.json` beside `a.parquet` refuses the config as `not-parquet`. `datasets` 5.2.0 fails there too. Name the Parquet file in the `data_files`.
- **It does not always read the Parquet files of a dataset with no configs in its card.** `datasets` reads each split by its most common suffix there, and leaves the other files out. So `a.parquet` beside `stats.json` loads, and `undeclared` has `stats.json`. With `b.csv` and `c.csv` in the split of `a.parquet`, or with `test.csv` as a split of its own, the config is refused as `mixed-formats` (#11039). When a split has a data file of another format, each suffix counts here, also one that `datasets` does not know. So two `.py` files beside `a.parquet` and `stats.json` refuse the config, and `datasets` loads `a.parquet`.
- **It does not read a commit whose only download was one file by its name.** `hf` writes no listing file for such a download, so the dataset is unavailable. A whole download, one with `--include`, and one of two files or more write it.
- **It does not find a dataset with no owner**, such as `squad`. The `repository` has to be `<owner>/<name>`.
- **It does not name every file that it leaves out.** A `.parq` file is no Parquet file here, and is in no config and not in `undeclared`. A data file of another format that is hidden or has capitals in its suffix is not there either.
- **It does not refuse a config for a Parquet file in a hidden folder that the glob of its `data_dir` does not match.** `*` does not match `.old`, as in `datasets`. So `.old/a.parquet` does not refuse that config, and `undeclared` names it when no resolved config has it ([ADR 0003](./docs/adr/0003-a-left-over-parquet-file-refuses-a-config-with-no-data-files-and-a-left-over-file-of-another-format-is-only-reported.md)).
- **It does not take shards that count from 1** in a written folder. The number `00000` is then missing, and the config is refused as `missing-shard`.
- **It does not know that a program is still writing a folder.** A written folder can be refused for a missing shard until the program has ended.
- **It does not see each moment of a running download.** In a `--local-dir`, `hf` replaces a file before it writes its record. Until the first record of the new commit is there, a pass has the new bytes at the old commit. After that record, a replaced file with its old record is missing. If the download stops there, the folder stays so until the next download ([ADR 0002](./docs/adr/0002-the-commit-of-a-local-dir-folder-is-the-commit-of-its-newest-record.md)).
- **It does not load one config when another fails.** That is the job of the caller. `select` stops only for the configs that you name, so select them one at a time to keep the good ones. The source package makes one selection for all its configs, so one missing file stops all of them (#10606).

## Who uses it

| Consumer                                                                                                         | How                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                | Record |
| ---------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------ |
| [`@eltjs/source-hugging-face-dataset`](../../../sources/hugging-face/dataset/src/hugging-face-dataset-source.ts) | Makes a stream of each config that `select` gives, with one `read` for all of them. It deletes the rows of a file that the commit does not have any more. A `WrittenListing` makes a [table that is a scan](../../../sources/hugging-face/dataset/src/written-config-table.ts), and any other listing one that is a [manifest](../../../sources/hugging-face/dataset/src/config-table.ts). It gives `undeclared` in the coverage of each stream, takes its change signal from `HuggingFaceDatasetVersion`, and writes column comments from `parseDatasetFeatures`. It calls an `IncompleteDatasetError` transient, and the other two classes errors of the config. | #10078 |

## The same concepts in other systems

| Concept                                      | Other systems                                                                                                                                                                                                                                                                |
| -------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The listing file as the manifest of a commit | `hf` uses the same file for its own check of an incomplete snapshot: `_raise_if_incomplete_snapshot` in [`_snapshot_download.py`](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_snapshot_download.py) of `huggingface_hub` 2.7.0, line 568 |
| Configs, splits and `data_files`             | The [structure of a repository](https://huggingface.co/docs/datasets/repository_structure) in the docs of `datasets`. The Hub calls a config a [subset](https://huggingface.co/docs/hub/datasets-manual-configuration)                                                       |
| The features in the footer                   | `_build_metadata` in [`arrow_writer.py`](https://github.com/huggingface/datasets/blob/5.2.0/src/datasets/arrow_writer.py) of `datasets` 5.2.0, line 642                                                                                                                      |

This package departs from `datasets` 5.2.0 and `hf` in the next points. For none of them was a statement of the authors found that they chose their way on purpose. Their issues were not searched for one. The recorded answers of `datasets` are in [ported-from-datasets.md](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/hugging-face/docs/ported-from-datasets.md) of `@zukhruf/hugging-face`.

| Point                                               | `datasets` or `hf`                                                                                                                                                                                               | Here                                                                                                                                                                                                                                                                                                  |
| --------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A Parquet file that the search by names leaves over | `datasets` drops it with no message (recorded: `search-*-beside-*`)                                                                                                                                              | The config is refused as `unplaced-files`                                                                                                                                                                                                                                                             |
| Files of two formats                                | `datasets` takes the most common extension of the repository, and the files of another format are dropped or fail (recorded: `csv-split-beside-a-parquet-split`)                                                 | Each config is judged alone. In a dataset with no configs in its card, the files that `datasets` drops are in `undeclared`, and the config is refused as `mixed-formats` when `datasets` reads another format or fails. A config of a card with a file that is no Parquet is refused as `not-parquet` |
| A glob that matches no file                         | `datasets` says nothing when another glob matches, or in a later config (recorded: `glob-with-no-file-*`)                                                                                                        | The config is refused as `unmatched-pattern`                                                                                                                                                                                                                                                          |
| Two configs of one name in a card                   | In `datasets`, the last one wins with no message (recorded: `config-name-twice`)                                                                                                                                 | The dataset is refused as `refused-card`                                                                                                                                                                                                                                                              |
| A path out of the folder, such as `../a.parquet`    | `datasets` reads it in a local folder (recorded: `path-from-the-parent-folder`)                                                                                                                                  | The dataset is refused as `refused-card`                                                                                                                                                                                                                                                              |
| A data file that the card gives to no config        | `datasets` does not read it, with no message (recorded: `undeclared-file`)                                                                                                                                       | It is not read either, and `undeclared` names it                                                                                                                                                                                                                                                      |
| A file that two patterns of one split match         | `datasets` gives it twice (recorded: `file-of-two-*`)                                                                                                                                                            | It is in the split once                                                                                                                                                                                                                                                                               |
| A shard that is not there                           | No check of the shard numbers was found in `datasets`, whose pattern takes any number and any suffix ([`data_files.py`](https://github.com/huggingface/datasets/blob/5.2.0/src/datasets/data_files.py), line 41) | In a written folder, the config is refused as `missing-shard`. Shards with two suffixes are two sets. In the other two forms, the listing file names each shard                                                                                                                                       |
| The revision                                        | `hf download` and `load_dataset` take `main` ([docs](https://huggingface.co/docs/datasets/package_reference/loading_methods))                                                                                    | `revision` has [no default](#say-where-the-dataset-is)                                                                                                                                                                                                                                                |

## API

`DataFilesProblem` is a type of `@zukhruf/hugging-face`, `TargetGauge` is a class of `@zukhruf/async`, and `AttachedFolder` is a type of `@eltjs/sdk-parquet-files`. A program makes only a `CachedDataset`, a `DatasetFolder`, a `ConfigSelection` and a `HuggingFaceDatasetVersion` itself. So the block leaves out the other constructors, and what only a subclass uses. It also leaves out `origin` of a `DatasetListing`, which makes the errors about its files. The package does not export the type of `origin`.

```ts
abstract class HuggingFaceDataset {
  list(options?: DatasetReadOptions): Promise<DatasetListing>;
  read(options?: DatasetReadOptions): Promise<DatasetRevision>;
}

interface DatasetReadOptions {
  readonly signal?: AbortSignal;
}

class CachedDataset extends HuggingFaceDataset {
  constructor(options: CachedDatasetOptions);
  readonly revision: string;
}

interface CachedDatasetOptions {
  readonly cache: string;
  readonly repository: string;
  readonly revision: string;
}

class DatasetFolder extends HuggingFaceDataset {
  constructor(root: string);
}

class DatasetListing {
  readonly root: string;
  readonly commit: string | undefined;
  readonly paths: readonly string[];
  readonly missing: readonly string[];
  locate(paths: readonly string[]): readonly DatasetFile[];
}

interface DatasetFile {
  readonly path: string;
  readonly location: string;
}

class WrittenListing extends DatasetListing {
  readonly identity: string;
  readonly attachedFolders: ReadonlyMap<string, AttachedFolder>;
}

class DatasetRevision {
  readonly dataset: DatasetReference;
  readonly listing: DatasetListing;
  readonly readme: string | undefined;
  readonly standaloneYaml: string | undefined;
  readonly configsFile: string;
  readonly configs: readonly RevisionConfig[];
  readonly undeclared: readonly string[];
  select(selection?: ConfigSelection): readonly ResolvedConfig[];
}

class ConfigSelection {
  constructor(names?: readonly [string, ...string[]]);
  of(
    revision: Pick<DatasetRevision, 'dataset' | 'configs'>,
  ): readonly RevisionConfig[];
}

type DatasetReference =
  | {
      readonly kind: 'cached';
      readonly repository: string;
      readonly revision: string;
    }
  | { readonly kind: 'folder'; readonly root: string };

type RevisionConfig = ResolvedConfig | RefusedConfig;

interface ResolvedConfig {
  readonly kind: 'resolved';
  readonly name: string;
  readonly files: readonly [SplitFile, ...SplitFile[]];
}

interface SplitFile {
  readonly path: string;
  readonly partition: { readonly split: string };
}

interface RefusedConfig {
  readonly kind: 'refused';
  readonly name: string;
  readonly problems: readonly [ConfigProblem, ...ConfigProblem[]];
}

type ConfigProblem =
  | DataFilesProblem
  | {
      readonly kind: 'missing-shard';
      readonly config: string;
      readonly split: string;
      readonly file: string;
      readonly missing: readonly [number, ...number[]];
    }
  | {
      readonly kind: 'not-parquet';
      readonly config: string;
      readonly files: readonly [string, ...string[]];
    }
  | {
      readonly kind: 'mixed-formats';
      readonly config: string;
      readonly split: string;
      readonly files: readonly [string, ...string[]];
    };

type DatasetProblem =
  | ConfigProblem
  | { readonly kind: 'refused-card'; readonly reason: string }
  | {
      readonly kind: 'unknown-config';
      readonly config: string;
      readonly configs: readonly string[];
    };

class HuggingFaceDatasetVersion extends TargetGauge<string> {
  constructor(dataset: HuggingFaceDataset);
}

function parseDatasetFeatures(metadata: readonly FooterEntry[]): FooterFeatures;

interface FooterEntry {
  readonly key: string;
  readonly value: string | null;
}

type FooterFeatures =
  | {
      readonly kind: 'described';
      readonly columns: ReadonlyMap<string, DatasetFeature>;
    }
  | { readonly kind: 'absent' }
  | { readonly kind: 'unreadable'; readonly reason: string };

type DatasetFeature =
  | {
      readonly kind: 'class-label';
      readonly names: readonly [string, ...string[]];
    }
  | { readonly kind: 'image' }
  | { readonly kind: 'audio'; readonly samplingRate: number | undefined }
  | { readonly kind: 'list'; readonly item: DatasetFeature }
  | {
      readonly kind: 'struct';
      readonly fields: ReadonlyMap<string, DatasetFeature>;
    }
  | { readonly kind: 'other'; readonly type: string };

class RefusedDatasetError extends Error {
  readonly dataset: DatasetReference;
  readonly problem: DatasetProblem;
}

class IncompleteDatasetError extends Error {
  readonly files: readonly string[];
}

class DatasetUnavailableError extends Error {}
```

## Documentation

**Recipes**

- [List the files of each split of a cached dataset](./docs/recipes/list-the-files-of-each-split-of-a-cached-dataset.md)

**Decisions**

- [ADR 0001](./docs/adr/0001-the-listing-of-the-commit-is-the-manifest-and-a-commit-with-no-listing-is-unavailable.md): the listing of the commit is the manifest, and a commit with no listing is unavailable.
- [ADR 0002](./docs/adr/0002-the-commit-of-a-local-dir-folder-is-the-commit-of-its-newest-record.md): the commit of a `--local-dir` folder is the commit of its newest record.
- [ADR 0003](./docs/adr/0003-a-left-over-parquet-file-refuses-a-config-with-no-data-files-and-a-left-over-file-of-another-format-is-only-reported.md): a left-over Parquet file refuses a config with no `data_files`, and a left-over file of another format is only reported.
- [ADR 0004](./docs/adr/0004-the-repair-command-of-a-local-dir-folder-has-a-placeholder-since-nothing-that-hf-writes-there-names-the-dataset.md): the repair command of a `--local-dir` folder has a placeholder, since nothing that `hf` writes there names the dataset.

**Copied code**

- [Code copied between packages](./docs/copied-code.md): the layout of the hub cache, the name of a shard, two file names that `datasets` ignores, and the rule for a root.
