# A config is one stream, and the split of a row is in its key

Status: Accepted 2026-12-25 (backlog #10078).

Decision-makers: Ezz, who chose between a column for the split and a stream for each split, and the elt session of #10078, which recommended the column and wrote the rest. The context says who decided which part.

A Hugging Face dataset has one or more **configs**, and each config has one or more **splits**, such as `train` and `test`. This source gives the rows of a dataset as streams, so it must say what a config and a split become. These facts matter:

- **The leading tools agree on the config and not on the split.** Most of them have a table boundary at the config. For the split there is no majority: some make a table of it, and some make a column of it. [Confirmation](#confirmation) has the list.
- **One file can be in two splits of a config.** The [SDK](../../../../../sdks/hugging-face/dataset/CONTEXT.md) then gives the file once for each split. The path of the file and the place of the row are the same for both, so these two alone are no key.
- **The number of streams is different.** The dataset mbpp has 2 configs with 4 splits each ([SDK README](../../../../../sdks/hugging-face/dataset/README.md#use-it)). That is 2 streams when the split is a field, and 8 with a stream for each split.

The tools did not decide the split, so the session asked Ezz on 2026-12-25: "In the Hugging Face source, what does a split (train, test, dev) of a config become?" It offered two options:

| Option, as the session wrote it | Its description                                                               |
| ------------------------------- | ----------------------------------------------------------------------------- |
| "A split column (Recommended)"  | "One stream per config; split is a column in the key. mbpp: 2 tables."        |
| "A stream per split"            | "One stream per config and split. mbpp: 8 tables; all splits need UNION ALL." |

Ezz picked the first one. The record has no reason from him. The session wrote the key as `split`, `file`, `row` in the paper of the round, with the rules for a split that a revision adds and for the order of the splits. Ezz approved that paper as a whole on the same day ("Go, as on paper (Recommended)"). That answer is not a choice on each of these rules.

## Decision

Each config is one stream, with the name of the config: a [config stream](../../CONTEXT.md). The primary key of the stream is `split`, `file`, `row`:

| Field   | What it holds                                             |
| ------- | --------------------------------------------------------- |
| `split` | The name of the split that has the row. It is never null  |
| `file`  | The path of the file, relative to the root of the dataset |
| `row`   | The place of the row in the file, from 0                  |

This holds for each form of a dataset: a cached dataset, a downloaded folder and a written folder.

The split field is a [key partition](../../../../parquet/files/CONTEXT.md#the-stream) of the base class: [`ConfigTable`](../../src/config-table.ts) gives `keyPartitions: ['split']` to `ListedTable`. That one path can be in a list twice, with other partition values, is a decision of the SDK for Parquet files ([ADR 0001](../../../../../sdks/parquet/files/docs/adr/0001-a-manifest-is-a-second-form-of-the-folder-and-its-files-carry-their-partition-values.md)).

## Considered Options

- **A stream for each config and split.** `datasets`, Spark and the dataset viewer do this. Ezz did not pick it. A question about all the splits needs a `UNION ALL`, and a split that a new revision adds is a new stream, which the host must name in a new copy. Its advantage is that a host can copy one split and leave out the others.
- **One stream for the whole dataset, with the config in a column.** Airbyte does this, with the data of each row in one object. Two configs can have different columns, so one stream with typed columns would have many nulls. In mbpp, the two configs have 3 of 9 columns in common.
- **The split as a field outside the key.** A file in two splits would give two rows with one key. `ListedTable` refuses such a list with a `TypeError` ([`listed-table.ts`](../../../../parquet/files/src/listed-table.ts)).

## Consequences

A copy of the stream has one of two [sync modes](../../../../../elt/README.md#sync-modes) ([`parquet-files-stream.ts`](../../../../parquet/files/src/parquet-files-stream.ts)). An incremental copy goes on from its last pass, and loads with `append_dedup`. A full refresh loads all the rows on each run. With `overwrite` or `overwrite_dedup`, the target then has only the rows of that run. With `append`, it also keeps the rows of the earlier runs, so each run adds all the rows again.

- **A split that a new revision, or a change of a written folder, adds is new rows.** It is not a new stream, and the split itself adds no column. A file of the new split can still have a column that no other file has. A run, or a watch that starts after the change, then gives the stream that column and loads the whole split. In a watch that already runs, each pass of that config fails at that file with a `ParquetFilesChangedError`, and the column does not load ([README of the base class](../../../../parquet/files/README.md#watch-the-folder), #10387). Start a new watch, or do a run. Until then, the rows of the new split depend on the sync mode:
  - A full refresh copy loads none of them.
  - An incremental copy can load a part of them, from before that file. It commits after the row group that brings the new or changed rows to 10,000, and then counts from 0 again ([ADR 0045 of elt](../../../../../elt/docs/adr/0045-a-snapshot-pass-keeps-its-snapshot-in-a-sqlite-index-and-a-whole-scan-commits-a-state-every-10000-changes.md)). The rows after the last commit do not load.
- **In an incremental copy, the rows of a file that moves to another split are deleted and loaded again.** The split is in the key, so each row gets a new key, although the bytes are the same. A split that gets another name has the same cost.
- **The rows of a file in two splits are stored twice**, once for each split. A query over the whole stream counts both. When the copy does not append, a query that groups by `file` and `row` has each row of the stream once, and a filter on one `split` has each row of that split once, but no row that is only in another split. With `append`, each run stores both again, and neither query tells the runs apart.
- **The order of the splits in the card is not kept.** No field has it. When a new card only has the splits in another order, an incremental copy writes no row. A full refresh loads all the rows, as on each run.
- **A host cannot leave out a split.** The option `configs` selects configs, and there is no option for splits ([`hugging-face-dataset-source.ts`](../../src/hugging-face-dataset-source.ts)). A reader filters with SQL.
- **A column of the files with the name `split` loads as `split_1`**, or under the next free name. This is a rule of the base class ([its README](../../../../parquet/files/README.md#read-the-columns)).
- **A file in two configs loads into both streams.** The config is not a field, so a row does not say which config it is from. The name of its stream does.

## Confirmation

The code and its tests are in commit `b8e399914`. The suite of the package passed 48 of 48 tests on 2026-12-25.

The tests in [`hugging-face-dataset-source.test.ts`](../../src/hugging-face-dataset-source.test.ts) use a cached dataset. The second one only discovers the streams. The others load into SQLite with an incremental copy (`append_dedup`):

| Test                                                                                                            | What it proves                                                                         |
| --------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| "each selected config is a stream with the rows of each of its splits, and a run with no change writes nothing" | A file in two splits gives its rows to each, and a file in two configs loads into both |
| "a stream has the split, the file and the row as its key, and then the columns of the files"                    | The primary key and the order of the fields                                            |
| "in a new revision, a split that it adds loads"                                                                 | 1 row written and none deleted, in the same stream                                     |
| "in a new revision, a file that another split names now moves its rows"                                         | 1 row written and 1 deleted                                                            |
| "in a new revision, a split that is gone loses its rows"                                                        | The rows of the split are deleted                                                      |
| "a column of the files with the name of a field of the key loads under the next free name"                      | `split_1` beside `split`                                                               |

A mutation is a small break of the code that a test must catch. With `keyPartitions: []` in `ConfigTable`, 3 of the 48 tests failed. The first test of the table is one of them.

A program ran these cases for this ADR, with the built packages and SQLite. Each pass was a `pipeline.run()`. The table is for an incremental copy (`incremental` with `append_dedup`). The numbers were the same for a cached dataset, a downloaded folder and a written folder. `hf` did not run: the program wrote the files of each form.

| What the new card or files change                   | First pass | Second pass: written | Second pass: deleted | Columns of the files after it |
| --------------------------------------------------- | ---------- | -------------------- | -------------------- | ----------------------------- |
| The two splits are in the other order               | 3 rows     | 0                    | 0                    | `id`                          |
| A new split with a file of 1 row                    | 2 rows     | 1                    | 0                    | `id`                          |
| A new split whose file has one more column, `extra` | 2 rows     | 1                    | 0                    | `id`, `extra`                 |
| A new split that names the file of 2 rows again     | 2 rows     | 2                    | 0                    | `id`                          |
| Each of the two files is in another split           | 3 rows     | 3                    | 3                    | `id`                          |

The program also ran the cases with a full refresh, for each of the three forms. Each pass was a `pipeline.run()` here too, and reported all the rows of its card as written, and none as deleted. The result depends on how the copy loads:

- **With `overwrite` and with `overwrite_dedup`**, the table had the same columns as after the incremental copy, and as many rows in each split. When only the order of the splits changed, the pass reported 3 rows, but SQLite changed no stored row.
- **With `append`**, the table also kept the rows of the first pass. When only the order of the splits changed, it had 6 rows in place of 3.

Another program ran a watch over the split `train`, and then a new split `test` came. The files of the new split are in the order of the table. The table is for an incremental copy, and the numbers were the same for the three forms. In each case, 5 passes failed, and the watch did not end. The columns of the files were `id` during the watch, and `id` and `extra` after a new watch or a `pipeline.run()`, which wrote the same number of rows:

| Files of the new split                                       | Rows of the split after the failed passes | Rows that a new watch or a run wrote |
| ------------------------------------------------------------ | ----------------------------------------- | ------------------------------------ |
| 3 rows, then 1 row with `extra`                              | 0                                         | 4                                    |
| 9,999 rows, then 1 row with `extra`                          | 0                                         | 10,000                               |
| 10,000 rows, then 1 row with `extra`                         | 10,000                                    | 1                                    |
| 25,000 rows in row groups of 10,000, then 1 row with `extra` | 20,000                                    | 5,001                                |
| 1 row with `extra`, then 12,000 rows                         | 0                                         | 12,001                               |
| Only 1 row with `extra`                                      | 0                                         | 1                                    |

A new split of 3 rows with only the column `id` loaded in the running watch. With a full refresh, the program ran a written folder with a file of 12,000 rows before the file with `extra`, a file of 3 rows before it, and a file of 12,000 rows after it. The failed passes loaded no row, with `overwrite`, `overwrite_dedup` and `append`. The clock of the watch was 100 times as fast as a real one, so that the program did not wait for the retries.

What the leading tools do:

| Tool                                                                                                                                                                                                                                               | A config becomes                               | A split becomes                                                 |
| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------- | --------------------------------------------------------------- |
| `datasets` ([parquet.py, lines 139 to 168](https://github.com/huggingface/datasets/blob/adb6f8cb62607f6f13440a474a4b02877f81fc72/src/datasets/packaged_modules/parquet/parquet.py#L139-L168))                                                      | What the caller picks by name, with one schema | One `Dataset` for each split, in a dictionary                   |
| Spark, with `pyspark_huggingface` ([huggingface_source.py, lines 88 to 120](https://github.com/huggingface/pyspark_huggingface/blob/79a49b8d6217032b9678f6786effa2f29f5cf30e/pyspark_huggingface/huggingface_source.py#L88-L120))                  | The option `config`                            | The option `split`, by default `train`: one frame for each pair |
| Dataset viewer ([parquet.md, line 16](https://github.com/huggingface/dataset-viewer/blob/a0a5d3cee24c228d06c4df7e9442a4f340883191/docs/source/parquet.md#L16))                                                                                     | A field of each listed file, and a folder      | The same: one table for each pair                               |
| Croissant metadata of the viewer ([croissant_crumbs.py, lines 95 to 109](https://github.com/huggingface/dataset-viewer/blob/a0a5d3cee24c228d06c4df7e9442a4f340883191/services/worker/src/worker/job_runners/dataset/croissant_crumbs.py#L95-L109)) | One record set, which is a table               | A column `split`                                                |
| dlt, which only writes such a dataset ([filesystem.py, lines 1777 to 1792](https://github.com/dlt-hub/dlt/blob/75950668a83fcacd60f03bf5d0cd7654f155199b/dlt/destinations/impl/filesystem/filesystem.py#L1777-L1792))                               | One table                                      | Always `train`                                                  |
| Airbyte ([manifest.yaml, lines 48 to 65](https://github.com/airbytehq/airbyte/blob/ab668d2438f7cbf1a170860bb70e6c143c0c05ff/airbyte-integrations/connectors/source-hugging-face-datasets/manifest.yaml#L48-L65))                                   | Nothing: one stream `rows` for all             | A part of the column `config`, as `dataset::config::split`      |

The specification of Croissant gives a reason for the column: a field that refers to the list of the splits lets a consumer load one split ([croissant-spec.md, lines 1640 to 1694](https://github.com/mlcommons/croissant/blob/4a987a44e000d7c8cbffcf00c9e41f8551056978/docs/croissant-spec.md#L1640-L1694)).
