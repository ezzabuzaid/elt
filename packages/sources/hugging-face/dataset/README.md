# @eltjs/source-hugging-face-dataset

A Hugging Face dataset is on this disk, and you want its rows in a database. This package is the elt source for it. Each config of the dataset is one stream, and each row says which split it is from. The files give the fields, so you declare no schema.

An incremental copy loads what changed since the last run. It reads the rows of only the files that changed and of the files [whose fields change because of another file](#load-only-what-changed), and it writes only the rows that differ. **When a file is no longer in the dataset, its rows are deleted**, but not in [the cases where the run fails](#know-which-rows-a-run-deletes). The source uses no network. It finds the dataset with [@eltjs/sdk-hugging-face-dataset](../../../sdks/hugging-face/dataset/README.md), and it loads the files as the `ParquetSource` of [@eltjs/source-parquet-files](../../parquet/files/README.md) does.

The words in these documents have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md).

## Use it

```sh
npm install @eltjs/source-hugging-face-dataset @eltjs/sdk-hugging-face-dataset @eltjs/elt @eltjs/elt-sqlite @zukhruf/async @zukhruf/sqlite-open
```

The package has ES modules only. Its one entry is `@eltjs/source-hugging-face-dataset/hugging-face-dataset-source`. This repository runs it on Node.js 26.

The example needs no download: a program writes the dataset itself. The folder `shop` has a card with two configs, and the config `reviews` has two splits. The program uses [hyparquet-writer](https://www.npmjs.com/package/hyparquet-writer) (`npm install hyparquet-writer`):

```ts title="write-reviews.ts"
import { mkdir, writeFile } from 'node:fs/promises';

import { parquetWriteBuffer } from 'hyparquet-writer';

const card = `---
configs:
  - config_name: reviews
    data_files:
      - split: train
        path: reviews/train.parquet
      - split: test
        path: reviews/test.parquet
  - config_name: products
    data_files: products.parquet
---
# Shop reviews
`;

// What the library datasets writes in the footer of a file about its columns.
const features = JSON.stringify({
  info: {
    features: {
      text: { dtype: 'string', _type: 'Value' },
      label: { names: ['neg', 'pos'], _type: 'ClassLabel' },
    },
  },
});

const reviews = (text: string[], label: number[]) =>
  new Uint8Array(
    parquetWriteBuffer({
      columnData: [
        { name: 'text', type: 'STRING', data: text },
        { name: 'label', type: 'INT32', data: label },
      ],
      kvMetadata: [{ key: 'huggingface', value: features }],
    }),
  );

await mkdir('shop/reviews', { recursive: true });
await writeFile('shop/README.md', card);
await writeFile(
  'shop/reviews/train.parquet',
  reviews(['Broke in a day', 'Works well'], [0, 1]),
);
await writeFile('shop/reviews/test.parquet', reviews(['Too loud'], [0]));
await writeFile(
  'shop/products.parquet',
  new Uint8Array(
    parquetWriteBuffer({
      columnData: [{ name: 'name', type: 'STRING', data: ['Kettle', 'Fan'] }],
    }),
  ),
);
```

This program loads both configs into a SQLite file and prints the reviews:

```ts title="load-reviews.ts"
import { resolve } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { DatasetFolder } from '@eltjs/sdk-hugging-face-dataset';
import { HuggingFaceDatasetSource } from '@eltjs/source-hugging-face-dataset/hugging-face-dataset-source';

const shop = new HuggingFaceDatasetSource({
  name: 'shop',
  dataset: new DatasetFolder(resolve('shop')),
});
const sqlite = new SQLiteDestination({ path: './shop.sqlite' });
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
      name: 'shop',
      source: shop,
      destination: sqlite,
      steps: [
        new Copy({ name: 'reviews' }, sqlite.table('reviews'), {
          id: 'reviews',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
        new Copy({ name: 'products' }, sqlite.table('products'), {
          id: 'products',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
      ],
    }),
  ],
});

for (const { copy, count, deleted } of await pipeline.run())
  console.log(copy.from.name, { count, deleted });

using database = open(sqlite.path, { readOnly: true });
const rows = database
  .prepare(
    'SELECT split, file, "row", text, label FROM reviews ORDER BY split, "row"',
  )
  .all();
for (const row of rows) console.log(Object.values(row).join(' | '));
```

Output of the first run:

```
reviews { count: 3, deleted: 0 }
products { count: 2, deleted: 0 }
test | reviews/test.parquet | 0 | Too loud | 0
train | reviews/train.parquet | 0 | Broke in a day | 0
train | reviews/train.parquet | 1 | Works well | 1
```

- `count` is the number of rows that the run wrote. A second run with the same files prints `{ count: 0, deleted: 0 }` for both streams, and then the same rows.
- The host applies `warehouse` before the first load. See [the warehouse](../../../destinations/sqlite/README.md#the-warehouse) of the SQLite destination.
- A `Copy` names its stream with the name of the config. A dataset with no card has the one config `default`. SQLite reads that word as a keyword, so write a table of that name as `"default"` in SQL.
- For a dataset that `hf download` brought, only the option `dataset` is different, as the next section shows.

## Say which dataset to load

| Option    | Takes                                                                                                                                                                                                                                                                   |
| --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`    | Your name for the dataset. The identity of the source is `hugging-face:<name>`, and the checkpoints are kept under it. So a new revision, or a dataset that moves on the disk, keeps them ([src/hugging-face-dataset-source.ts](./src/hugging-face-dataset-source.ts)). |
| `dataset` | A `CachedDataset` or a `DatasetFolder` of the SDK, which says where the dataset is.                                                                                                                                                                                     |
| `configs` | The configs that are streams: a list of one or more names. Leave it out for every config. An empty list is refused with a `TypeError`.                                                                                                                                  |

```ts
import { CachedDataset } from '@eltjs/sdk-hugging-face-dataset';
import { HuggingFaceDatasetSource } from '@eltjs/source-hugging-face-dataset/hugging-face-dataset-source';

const mbpp = new HuggingFaceDatasetSource({
  name: 'mbpp',
  dataset: new CachedDataset({
    cache: '/Users/me/.cache/huggingface/hub',
    repository: 'google-research-datasets/mbpp',
    revision: '4bb6404fdc6cacfda99d4ac4205087b89d32030c',
  }),
  configs: ['sanitized'],
});
```

A dataset has one of three forms. The SDK says [how it finds each one](../../../sdks/hugging-face/dataset/README.md#say-where-the-dataset-is). The form decides what the source does when a file is not there:

| Form              | `dataset`                                                         | The list of its files is                   | A file that is not there                                                                                                                                                                                                             |
| ----------------- | ----------------------------------------------------------------- | ------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Cached dataset    | `new CachedDataset({ cache, repository, revision })`              | a manifest: the listing file of the commit | When the commit has the file and a selected config uses it, the run fails and deletes nothing. When a new commit does not have it, its rows are deleted, but not in [the cases where the run fails](#know-which-rows-a-run-deletes). |
| Downloaded folder | `new DatasetFolder(root)`, which `hf download --local-dir` filled | a manifest: the listing file of the commit | The same. A file that a new commit dropped loses its rows also when it is still in the folder.                                                                                                                                       |
| Written folder    | `new DatasetFolder(root)`, which a program wrote                  | a scan of the folder                       | Its rows are deleted, but not in [the cases where the run fails](#know-which-rows-a-run-deletes).                                                                                                                                    |

A selected config is one that `configs` names, or every config when you leave `configs` out. The last column is for an incremental copy and for a full refresh that overwrites. A full refresh with `append` keeps the rows of earlier runs ([sync modes](../../../elt/README.md#sync-modes)).

**In a cached dataset, a branch can delete rows, and a commit cannot.** With `revision: 'main'`, the next `hf download` can bring a commit that dropped a file. Give a commit to keep the rows as they are.

## Read the columns

Each stream has these fields, in this order ([src/config-table.ts](./src/config-table.ts), [the base](../../parquet/files/src/stream-fields.ts)):

| Field                    | Holds                                                                                                                                                                                       |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `split`                  | The name of the split that has the row, as text. It is never null.                                                                                                                          |
| `file`                   | The path of the file that has the row, from the root of the dataset.                                                                                                                        |
| `row`                    | The place of the row in its file, from 0.                                                                                                                                                   |
| each column of the files | The value in the file. It is null in the rows of a file that does not have the column. The base says [which field each Parquet type gives](../../parquet/files/README.md#read-the-columns). |

`split`, `file` and `row` are the primary key. **The split is in the key because one file can be in two splits.** Its rows then load one time for each split. With only `file` and `row`, the rows of the two splits would have the same key ([ADR 0001](./docs/adr/0001-a-config-is-one-stream-and-the-split-of-a-row-is-in-its-key.md)).

- **A column with the name of one of these fields gets the next free name.** A column `split` of the files loads as `split_1`, a column `file` as `file_1`, and a column `row` as `row_1` ([src/hugging-face-dataset-source.test.ts](./src/hugging-face-dataset-source.test.ts)).
- **A folder name such as `year=2024` gives no field.** Only the card, or the names of the files when the card names none, says which split a file has.

## Read what a column means

A column of labels holds numbers, such as 0 and 1. The library `datasets` writes in the footer of each file what the numbers mean. The source puts that into the description of the field, and the values stay as they are in the file ([ADR 0002](./docs/adr/0002-a-class-label-column-keeps-its-numbers-and-its-names-go-into-the-description.md)). This program prints the descriptions of the folder `shop`, and loads no row:

```ts title="describe-reviews.ts"
import { resolve } from 'node:path';

import { DatasetFolder } from '@eltjs/sdk-hugging-face-dataset';
import { HuggingFaceDatasetSource } from '@eltjs/source-hugging-face-dataset/hugging-face-dataset-source';

const shop = new HuggingFaceDatasetSource({
  name: 'shop',
  dataset: new DatasetFolder(resolve('shop')),
});
const catalog = await shop.discover({ signal: AbortSignal.timeout(60_000) });
const { primaryKey, jsonSchema } = catalog.get('reviews');

console.log(jsonSchema.description);
console.log('key:', primaryKey);
for (const [name, field] of Object.entries(jsonSchema.properties ?? {}))
  console.log(`${name}: ${field.description}`);
```

Output:

```
The rows of the config "reviews" of the Hugging Face dataset shop, each with its split.
key: [ 'split', 'file', 'row' ]
split: The split that has the row, such as train, as the card of the dataset names it, or the names of its files when the card names none.
file: The path of the file that has the row, below the folder of the source, with / between the names. A file that moves gets new rows.
row: The place of the row in its file, from 0. It is another one after a rewrite that puts a row before it.
text: The column text of the files: text.
label: The column label of the files: an integer. 0 is neg, 1 is pos.
```

A SQL destination keeps the descriptions for its readers. In SQLite, they are in [the view `catalog`](../../../destinations/sqlite/README.md#the-catalog).

These texts come after the name and the type of the column ([src/feature-comment.ts](./src/feature-comment.ts), [src/hugging-face-dataset-source.test.ts](./src/hugging-face-dataset-source.test.ts)):

| What the files say of the column                   | Text in the description                                        |
| -------------------------------------------------- | -------------------------------------------------------------- |
| A class label                                      | `0 is neg, 1 is pos.`                                          |
| A list of class labels                             | `In each item, 0 is O, 1 is B-PER.`                            |
| A struct with a class label in the field `verdict` | `In the field "verdict", 0 is O, 1 is B-PER.`                  |
| A picture                                          | `It is a picture.`                                             |
| A sound, with its sampling rate                    | `It is a sound, which the library datasets reads at 16000 Hz.` |
| Two files that disagree                            | `Its files do not agree on what its values mean.`              |
| Another feature, or nothing                        | No more than the name and the type                             |

- **Two files disagree when both have the column and say different things of it.** This is also so when one file gives label names and the other gives none. A file that does not have the column does not count.
- **The features only describe.** The file itself gives the type of each column. A footer with a text that is no JSON, or has another shape, stops no load.

## Load only what changed

This section is about an incremental copy. On each run, the source reads the list of files and opens the footer of each file of the selected configs. Then it reads the rows of the files that changed, and writes the rows that differ from those of the last read of the file. The last read can be some runs ago. The table is for a stream whose columns and their types are the same as at that read ([src/hugging-face-dataset-source.test.ts](./src/hugging-face-dataset-source.test.ts)):

| Change                                                                                    | What the run does                                                                                                                         |
| ----------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| No change, or a new commit that has the same file in the cache                            | Reads no row of the file and writes nothing.                                                                                              |
| The same bytes with another modification time, such as those of another blob in the cache | Reads the whole file and writes nothing.                                                                                                  |
| A file with other rows                                                                    | Reads the whole file, writes the rows that differ, and deletes the places that it no longer has.                                          |
| A new split                                                                               | Loads its rows into the same stream.                                                                                                      |
| A split, or a file of a split, that is gone from the card or the commit                   | Deletes its rows, but not in [the cases where the run fails](#know-which-rows-a-run-deletes), such as a card that still names the file.   |
| A file that the card moves to another split                                               | Deletes its rows and writes them again with the new split, since the split is in the key.                                                 |
| A config that is gone                                                                     | Fails for that config, or for every config when `configs` names it, and deletes nothing: see [the limits](#what-the-package-does-not-do). |

- **In a cached dataset, all configs of one pass are of one commit.** The source reads the dataset one time for all its streams, so a branch that moves during the pass cannot mix two commits. In a downloaded folder, `hf` replaces the files in place, so a pass during a download can load rows of two commits ([limits of the SDK](../../../sdks/hugging-face/dataset/README.md#what-the-package-does-not-do)). A written folder has no commit.
- **A change of the columns can write rows of a file that did not change.** The run reads such a file again when another file gives a column of it another type or another field name ([the base](../../parquet/files/src/stream-fields.ts)). A column that only other files have does not make the run read it, when the columns of the file keep their types and field names. But the next read of the file, such as after another modification time, writes its rows when the stream has other column names than at the last read. The base has [the cases of a new column and a wider type](../../parquet/files/README.md#load-only-what-changed).

## Know which rows a run deletes

For a cached dataset and a downloaded folder, the listing file of the commit decides. The run needs each file of the selected configs, and the card files `README.md` and `.huggingface.yaml` when the commit has them. When one of these is not on the disk, the run fails with an `IncompleteDatasetError` and deletes nothing, in both sync modes. A missing file of a config that is not selected stops nothing. In the cache, `hf` moves the ref of a branch before it brings the files, so a run during a download meets this case ([ADR 0001 of the SDK](../../../sdks/hugging-face/dataset/docs/adr/0001-the-listing-of-the-commit-is-the-manifest-and-a-commit-with-no-listing-is-unavailable.md)).

For a written folder, nothing names the files, so the list is a scan. A file that the scan does not find can be deleted, or away with its disk. In an incremental copy, the base compares the folders of each scan with those of the last pass. It refuses the pass when it finds that files can be away. Its table says [what a scan deletes and refuses](../../parquet/files/README.md#know-which-rows-a-run-deletes).

In the next cases the SDK stops the run before the base looks at the files, in both sync modes. No row is deleted:

| What happened                                                                      | Form           | Error                     |
| ---------------------------------------------------------------------------------- | -------------- | ------------------------- |
| The dataset is not on the disk                                                     | All three      | `DatasetUnavailableError` |
| A link in the folder leads to nothing                                              | Written folder | `DatasetUnavailableError` |
| An empty folder is in the place of the root                                        | Written folder | `RefusedDatasetError`     |
| A path or a glob that the card gives to a selected config matches no file any more | All three      | `RefusedDatasetError`     |
| One shard of a selected config, such as `train-00001-of-00002.parquet`, is missing | Written folder | `RefusedDatasetError`     |
| The dataset has no data file any more                                              | All three      | `RefusedDatasetError`     |

**So a new commit that drops a file and still names it in the card deletes nothing.** The run fails until the card is corrected, or until `configs` leaves that config out. When a glob of the card still matches another file, the run succeeds and the rows of the dropped file are deleted.

## Know what was loaded

[Coverage](../../../elt/README.md#coverage) is what the source says of its own scope. The view `extraction_coverage` of a SQL destination has it for each stream. Its `selection` has:

| Key          | Holds                                                                                                                                                                                                                                                     |
| ------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `config`     | The name of the config.                                                                                                                                                                                                                                   |
| `revision`   | Only for a cached dataset: the revision that the host asked for. A branch stays the name of the branch, so it does not say which commit a pass read.                                                                                                      |
| `undeclared` | The data files of the whole dataset that no config had when the source last read it. Their rows are in no stream. The SDK says [which files are there](../../../sdks/hugging-face/dataset/README.md#read-the-configs), and that the list is not complete. |

An example is `{"config":"search","revision":"main","undeclared":["forgotten.parquet"]}`.

## Watch the dataset

`pipeline.watch()` checks the dataset every 60 seconds, and a check opens no data file ([elt](../../../elt/README.md#watch-for-changes)). One gauge serves all streams of the source, so a change runs every copy of the source again. For a config whose files did not change, an incremental copy writes nothing, and a full refresh copy writes all its rows again. After the first pass, these changes start a pass:

| Form                                   | What wakes the streams                                                                                                |
| -------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| Cached dataset, with a branch or a tag | The ref leads to another commit after an `hf download`, or a file of the commit comes, goes away or is written again. |
| Cached dataset, with a commit          | A file of the commit comes, goes away or is written again. A branch that moves does nothing.                          |
| Downloaded folder                      | A download brings a record of another commit, or a file of the commit comes, goes away or is written again.           |
| Written folder                         | A file is added, removed, renamed or written again.                                                                   |

- Each file counts, also the card and a file that no config has ([the gauge](../../../sdks/hugging-face/dataset/README.md#watch-the-dataset-for-changes) of the SDK).
- For all forms, a dataset that goes away or comes back is a change too.
- A watch asks no server. Something else has to run `hf download`.

## Errors

The [failure type](../../../elt/README.md#failure-types) says what helps. elt tries a `transient` failure again: a run until 5 failures in a row, and a watch for as long as it runs ([ADR 0043 of elt](../../../elt/docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)). Only you can fix a `config` failure.

| Error                                                                                                | When                                                                                                                                                                                                                                                                       | Type                                          |
| ---------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------- |
| `IncompleteDatasetError` of the SDK                                                                  | A file of a selected config, or a card file, is in the commit and not on the disk, such as during a download. Or the card changed while the source read it. The SDK has [each message and its repair](../../../sdks/hugging-face/dataset/README.md#an-incomplete-dataset). | `transient`                                   |
| `MissingListedFileError` of [@eltjs/sdk-parquet-files](../../../sdks/parquet/files/README.md#errors) | A file went away between the check of the dataset and the listing of the stream.                                                                                                                                                                                           | `transient`                                   |
| `RefusedDatasetError` of the SDK                                                                     | The card breaks a rule, a config in `configs` is not there, or a selected config is refused, for example because a path in the card matches no file. The SDK has [each kind and its repair](../../../sdks/hugging-face/dataset/README.md#a-refused-dataset).               | `config`                                      |
| `DatasetUnavailableError` of the SDK                                                                 | Nothing says which files the dataset has: it is not on the disk, its commit has no listing file, or the system does not let the process read it. The SDK has [each case and its repair](../../../sdks/hugging-face/dataset/README.md#an-unavailable-dataset).              | `config`                                      |
| `TypeError` of elt: `Unknown stream: <name>`                                                         | A `Copy` names a config that is no stream of the source.                                                                                                                                                                                                                   | `config`                                      |
| `TypeError` of the SDK                                                                               | `configs` is an empty list, or an argument of the dataset is [wrong](../../../sdks/hugging-face/dataset/README.md#a-wrong-argument).                                                                                                                                       | thrown when the source or the dataset is made |

- The other errors are of the base, such as a type conflict of two files or a value that is unstorable: see [its errors](../../parquet/files/README.md#errors).
- **`pipeline.run()` gives the message of a transient failure only after its last attempt.** One live run with a missing file of a downloaded folder made 5 attempts, and took 299 seconds before it failed (2026-12-25, #10078).
- `pipeline.run()` rejects with a `PipelineError`, whose `results` have the `failures` of each copy.

## What the package does not do

- **It does not load the other selected configs when one of them fails its check.** The source makes one selection for all its streams, so a missing file or a refused config stops each of them (#10606). In a cached dataset and a downloaded folder, a file is missing when the commit has it and the disk does not. In a written folder, nothing says that a file is missing. But a config of a written folder is refused when a shard is not there, such as the second one of `train-00000-of-00002.parquet`. In all three forms, a config is refused when a path or a glob of the card matches no file. Name the good configs in `configs` to load them: a config that is not selected stops nothing.
- **It cannot always tell a deleted file of a written folder from one that is away.** In an incremental copy, the guard of the base stops the run in most cases where files are away, and not in all. For example, when another folder with fewer files is in the place of the root, and no selected config is refused, the rows of the missing files are deleted. The base has [the list of the cases that are not protected](../../parquet/files/README.md#know-which-rows-a-run-deletes) and [the reasons](../../parquet/files/docs/adr/0001-a-table-says-whether-its-list-is-a-manifest-or-a-scan-and-the-base-guards-every-scan.md).
- **A full refresh of a written folder does not have that guard.** When a linked folder is empty and the config still has another file, the run can succeed, and an overwrite then leaves out the rows of the linked folder. They are back when a later run finds the files again. A cached dataset and a downloaded folder fail for a missing file of a selected config in both sync modes.
- **It does not shorten a long description.** All label names of a column go into its description. The code of the SQL Server destination refuses a description of more than 7,500 bytes with a `TypeError` ([sql-server-descriptions.ts](../../../destinations/sqlserver/src/sql-server-descriptions.ts)). A column `label` with the 1,000 names `label0` to `label999` has a description of 33,644 bytes by that count. This limit was read in the code, and not run on a server (#11025). The same column loads into SQLite.
- **It does not delete the rows of a config that is gone.** When the card loses a config that a `Copy` names, the result depends on `configs`, and no row is deleted ([src/hugging-face-dataset-source.test.ts](./src/hugging-face-dataset-source.test.ts)):
  - With `configs` left out, a run fails for that copy with `Unknown stream: <name>` (#11026), and the other configs load. In a watch that already runs, the copy fails with a `ParquetFilesChangedError`.
  - When `configs` names the config, a run fails for every stream with a `RefusedDatasetError`. A watch that already runs does the same.
- **A watch finds a new column or a new config only when it starts.** A changed file with a new column fails its config with a `ParquetFilesChangedError`, and the other configs go on. An incremental copy can already have loaded a part of the rows before the failure ([ADR 0001](./docs/adr/0001-a-config-is-one-stream-and-the-split-of-a-row-is-in-its-key.md#consequences)). Start a new watch, or do a run, to load it (#10387). A new config gives no error and no rows. Add a `Copy` for it and start again.
- **It does not download.** It reads only what is on the disk. When a command can repair the dataset, the error of the SDK has the `hf download` command.
- **It reads only Parquet files.** The source loads the rows of Parquet files. The SDK says which files [refuse a dataset](../../../sdks/hugging-face/dataset/README.md#a-refused-dataset), which are [only reported](../../../sdks/hugging-face/dataset/README.md#read-the-configs), and [what else it does not take](../../../sdks/hugging-face/dataset/README.md#what-the-package-does-not-do).

## The same concepts in other systems

Most of these tools make a config the limit of a table. For the split, they do not agree.

| Concept                           | Other systems                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| --------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A config is one stream            | `datasets` loads [one config, with one schema](https://github.com/huggingface/datasets/blob/adb6f8cb62607f6f13440a474a4b02877f81fc72/src/datasets/packaged_modules/parquet/parquet.py#L139-L168). Spark has [an option `config`](https://github.com/huggingface/pyspark_huggingface/blob/79a49b8d6217032b9678f6786effa2f29f5cf30e/pyspark_huggingface/huggingface_source.py#L88-L120). Airbyte's source has [one stream `rows`](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/airbyte-integrations/connectors/source-hugging-face-datasets/manifest.yaml#L48-L65) for all configs                                                                                                                                                    |
| The split is a field of the row   | The Croissant metadata of the dataset viewer has [a field `split`](https://github.com/huggingface/dataset-viewer/blob/a0a5d3cee24c228d06c4df7e9442a4f340883191/services/worker/src/worker/job_runners/dataset/croissant_crumbs.py#L95-L109). The [Croissant specification](https://github.com/mlcommons/croissant/blob/4a987a44e000d7c8cbffcf00c9e41f8551056978/docs/croissant-spec.md#L1640-L1694) says that a consumer can then load one split. Airbyte puts the split into one text with the dataset and the config. In `datasets` and Spark, a split is a table of its own, and the dataset viewer lists [the files of each config and split](https://github.com/huggingface/dataset-viewer/blob/a0a5d3cee24c228d06c4df7e9442a4f340883191/docs/source/parquet.md#L16) |
| The card says which files to read | `datasets` reads the card, and so does Spark, through `datasets`. DuckDB reads [the files of a glob](https://github.com/duckdb/duckdb-httpfs/blob/8cdd0482a9682f4d1111aa35b645bab0c20225fa/src/hffs.cpp#L217-L281) that the user writes, with no config and no split                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |

## API

`Stream`, `ExtractionCoverage` and `FailureType` are of `@eltjs/elt`. `HuggingFaceDataset`, the base class of `CachedDataset` and `DatasetFolder`, is of `@eltjs/sdk-hugging-face-dataset`. The [API of the base](../../parquet/files/README.md#api) has the other members of `ParquetSource`. The block leaves out the protected members `tables` and `versions`, which the source implements for the base.

```ts
class HuggingFaceDatasetSource extends ParquetSource {
  constructor(options: HuggingFaceDatasetSourceOptions);
  readonly identity: string; // hugging-face:<name>
  coverage(stream: Stream): ExtractionCoverage;
  failureType(error: unknown): FailureType;
}

interface HuggingFaceDatasetSourceOptions {
  readonly name: string;
  readonly dataset: HuggingFaceDataset;
  readonly configs?: readonly [string, ...string[]];
}
```

## Documentation

**Recipes**

- [Load a cached dataset at a commit and ask it a question with SQL](./docs/recipes/load-a-cached-dataset-at-a-commit-and-ask-it-a-question-with-sql.md)

**Decisions**

- [ADR 0001](./docs/adr/0001-a-config-is-one-stream-and-the-split-of-a-row-is-in-its-key.md): a config is one stream, and the split of a row is in its key.
- [ADR 0002](./docs/adr/0002-a-class-label-column-keeps-its-numbers-and-its-names-go-into-the-description.md): a class label column keeps its numbers, and its names go into the description.
