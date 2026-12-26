# Recipe: Load a cached dataset at a commit and ask it a question with SQL

**Use case.** [mbpp](https://huggingface.co/datasets/google-research-datasets/mbpp) is a public dataset of small Python tasks, each with its tests. It has two configs, `full` and `sanitized`, and each has the splits `prompt`, `test`, `train` and `validation`. You want to know how many tasks and how many tests each split has, and to ask more questions later. You want to ask them in SQL, from a SQLite file, so the rows must be in its tables.

Without the package, a program that reads each `.parquet` file gets rows that do not say their config or their split: no column has them, and the card (`README.md`) gives them. Such a program can also take a dataset whose download did not end for the whole dataset.

**What you need.**

- **`hf`**, the command of [huggingface_hub](https://huggingface.co/docs/huggingface_hub/guides/cli). The dataset is public, so you need no account.
- **Node.js 26.** It runs the `.ts` file as it is.
- **The packages** that the program imports. Install them in a new folder:

```sh
npm install @eltjs/source-hugging-face-dataset @eltjs/sdk-hugging-face-dataset @eltjs/elt @eltjs/elt-sqlite @zukhruf/async @zukhruf/sqlite-open
```

## The steps

1. Download one commit of the dataset into a hub cache.
2. Make a `CachedDataset`. Give it the absolute path of the hub cache, the name of the dataset, and the commit in `revision`.
3. Make a `HuggingFaceDatasetSource`. Give it a `name`, the dataset, and the configs that you want in `configs`.
4. Make a `SQLiteDestination`, and apply the `warehouse` declaration to its file.
5. Declare a `Copy` for each config, with an `id`, the sync mode `incremental` and the destination sync mode `append_dedup`.
6. Run the pipeline.
7. Ask your question in SQL.

## The program

First download the dataset. This command makes the hub cache `hub` in the current folder:

```sh
hf download google-research-datasets/mbpp --repo-type dataset --revision 4bb6404fdc6cacfda99d4ac4205087b89d32030c --cache-dir hub
```

Save the program beside the folder `hub`, and run it with `node ask-mbpp.ts`. It loads the two configs into two tables of `mbpp.sqlite`, and then runs the same pipeline again. After that it counts the rows of each split and asks the question.

```ts title="ask-mbpp.ts"
import { join } from 'node:path';

import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import { Connection, Copy, Pipeline } from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';
import { CachedDataset } from '@eltjs/sdk-hugging-face-dataset';
import { HuggingFaceDatasetSource } from '@eltjs/source-hugging-face-dataset/hugging-face-dataset-source';

const mbpp = new HuggingFaceDatasetSource({
  name: 'mbpp',
  dataset: new CachedDataset({
    cache: join(import.meta.dirname, 'hub'),
    repository: 'google-research-datasets/mbpp',
    revision: '4bb6404fdc6cacfda99d4ac4205087b89d32030c',
  }),
  configs: ['full', 'sanitized'],
});
const sqlite = new SQLiteDestination({
  path: join(import.meta.dirname, 'mbpp.sqlite'),
});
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
      name: 'mbpp',
      source: mbpp,
      destination: sqlite,
      steps: [
        new Copy({ name: 'full' }, sqlite.table('mbpp_full'), {
          id: 'mbpp-full',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
        new Copy({ name: 'sanitized' }, sqlite.table('mbpp_sanitized'), {
          id: 'mbpp-sanitized',
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
      ],
    }),
  ],
});

for (const title of ['Pass 1: the first load', 'Pass 2: no change']) {
  console.log(title);
  for (const { copy, count, deleted } of await pipeline.run())
    console.log(`  ${copy.from.name}: written ${count}, deleted ${deleted}`);
}

using database = open(sqlite.path, { readOnly: true });

console.log('Rows of each split');
const splits = database
  .prepare(
    `SELECT 'mbpp_full' AS name, split, count(*) AS tasks
     FROM mbpp_full GROUP BY split
     UNION ALL
     SELECT 'mbpp_sanitized', split, count(*)
     FROM mbpp_sanitized GROUP BY split
     ORDER BY name, split`,
  )
  .all();
for (const { name, split, tasks } of splits)
  console.log(`  ${name} | ${split} | ${tasks}`);

console.log('Tasks and tests of each split of full');
const answer = database
  .prepare(
    `SELECT split, count(*) AS tasks,
       sum(json_array_length(test_list)) AS tests
     FROM mbpp_full GROUP BY split ORDER BY split`,
  )
  .all();
for (const { split, tasks, tests } of answer)
  console.log(`  ${split} | ${tasks} | ${tests}`);

console.log('Coverage of the last pass');
const coverage = database
  .prepare(
    `SELECT selection FROM extraction_coverage
     WHERE attempt_id = (SELECT max(attempt_id) FROM extraction_coverage)
     ORDER BY stream`,
  )
  .all();
for (const { selection } of coverage) console.log(`  ${selection}`);
```

Output of the first run, with `hf` 2.7.0 and Node.js 26.15.0:

```
Pass 1: the first load
  full: written 974, deleted 0
  sanitized: written 427, deleted 0
Pass 2: no change
  full: written 0, deleted 0
  sanitized: written 0, deleted 0
Rows of each split
  mbpp_full | prompt | 10
  mbpp_full | test | 500
  mbpp_full | train | 374
  mbpp_full | validation | 90
  mbpp_sanitized | prompt | 7
  mbpp_sanitized | test | 257
  mbpp_sanitized | train | 120
  mbpp_sanitized | validation | 43
Tasks and tests of each split of full
  prompt | 10 | 30
  test | 500 | 1500
  train | 374 | 1122
  validation | 90 | 270
Coverage of the last pass
  {"config":"full","revision":"4bb6404fdc6cacfda99d4ac4205087b89d32030c","undeclared":[]}
  {"config":"sanitized","revision":"4bb6404fdc6cacfda99d4ac4205087b89d32030c","undeclared":[]}
```

When you run the program again, pass 1 also writes 0 rows, because `mbpp.sqlite` has them. Delete that file to start from nothing.

## What the output shows

- **Each config is one table, and the split is a column.** `full` is in `mbpp_full` and `sanitized` is in `mbpp_sanitized`. Each table has the rows of its four splits, so `GROUP BY split` counts them. [ADR 0001](../adr/0001-a-config-is-one-stream-and-the-split-of-a-row-is-in-its-key.md) has the reasons.
- **Pass 2 writes nothing and deletes nothing.** No file changed, so the pass reads no rows of a file. See [Load only what changed](../../README.md#load-only-what-changed).
- **`full` has three tests for each task.** `test_list` is a list in the files and JSON text in SQLite, so [`json_array_length`](https://www.sqlite.org/json1.html#jarraylen) counts the tests of a row.
- **The coverage says what was loaded.** `revision` is the commit that the program asks for. `undeclared` is empty: the source found no data file that the configs of the card leave out. See [Know what was loaded](../../README.md#know-what-was-loaded).

## Things to know

- **The default hub cache is another folder.** Without `--cache-dir`, `hf` uses `~/.cache/huggingface/hub`. For a dataset that is there, give `join(homedir(), '.cache/huggingface/hub')` as the `cache`, with `homedir` from `node:os`. The SDK reads no environment variable, so give the path yourself when `HF_HUB_CACHE` moves the cache.
- **A commit never moves, and a branch can.** Each later pass at this commit has the same files, so it has no rows to delete. With `revision: 'main'`, a later `hf download` can move the branch on this disk to another commit. When the new commit does not have a file, the next pass deletes the rows of that file, but not in [the cases where the run fails](../../README.md#know-which-rows-a-run-deletes).
- **A file that is not downloaded yet is a transient failure.** When a file of one of your `configs` is missing, the pass fails with an `IncompleteDatasetError` and deletes nothing. The run tries again by itself, until 5 failures in a row ([ADR 0043 of elt](../../../../../elt/docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)). The message has the `hf download` command that brings the files. See [An incomplete dataset](../../../../../sdks/hugging-face/dataset/README.md#an-incomplete-dataset) of the SDK.
- **`extraction_coverage` has the revision that you asked for.** For a branch or a tag it has that name, and not the commit. Give a commit when you must know later which rows a result came from.
- **Keep the `name` of the source, the `name` of the connection and the `id` of each copy.** The checkpoints belong to them, and not to the revision. So when you change only `revision`, the next pass reads the rows of only the files that changed and of the files [whose fields change because of another file](../../README.md#load-only-what-changed). The test "a new revision reads only the file that changed, and writes only the rows that differ" is in [hugging-face-dataset-source.test.ts](../../src/hugging-face-dataset-source.test.ts).
- **For another dataset**, change the `repository`, the `revision`, the `configs`, the names, the copies and the SQL. `read()` of the SDK gives [the names of its configs](../../../../../sdks/hugging-face/dataset/README.md#read-the-configs). A dataset whose card names none, or that has no card, has the one config `default`. The columns `split`, `file` and `row` are in each table.

The [README](../../README.md) describes the package, and the [glossary](../../CONTEXT.md) gives the meaning of each word.
