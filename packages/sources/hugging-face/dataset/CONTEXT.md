# source-hugging-face-dataset

A host wants the rows of a Hugging Face dataset that is on this disk in its database. This source gives them as one stream for each config. The words for the dataset on the disk are in the glossary of the [SDK](../../../sdks/hugging-face/dataset/CONTEXT.md). The words for a stream of Parquet files are in the glossary of the [base](../../parquet/files/CONTEXT.md), source-parquet-files, whose `ParquetSource` this source extends. The words of all of elt are in the glossary of [elt](../../../elt/CONTEXT.md).

## Language

### The streams

**Name** (of the dataset):
What the host calls the dataset, in the option `name`. The identity of the source is `hugging-face:<name>`, and it is part of the [checkpoint stream](../../../elt/CONTEXT.md) of each copy. It has no path and no commit, so a new revision, or a dataset that moves on the disk, keeps the checkpoints (`src/hugging-face-dataset-source.ts`). The name is also in the description of each stream (`src/config-table.ts`).
_Avoid_: Repository (the option of a `CachedDataset` that says where the dataset is), path

**Config stream**:
The stream of one config, with the rows of each of its splits ([ADR 0001](./docs/adr/0001-a-config-is-one-stream-and-the-split-of-a-row-is-in-its-key.md)), under the name of the config (`src/hugging-face-dataset-source.test.ts`). The source gives one for each config, or only for those in the option `configs`. The [table](../../parquet/files/CONTEXT.md#the-stream) of the stream is a `ConfigTable`, which extends the `ListedTable` of the base (`src/config-table.ts`).
_Avoid_: Config table (that is the set of files, and not their rows), split stream, dataset stream (a dataset can have many)

**Written folder stream**:
The config stream of a written folder. This glossary makes the term. Its table is a `WrittenConfigTable`, whose list is a scan, because no manifest names the files of a written folder. So a file that is not in the list can be deleted, or away with its disk (`src/written-config-table.ts`). The list of a cached dataset or a downloaded folder is a manifest.
_Avoid_: Folder stream (a downloaded folder is a folder too), scanned stream

### The fields

**Split field**:
The field `split` of a config stream, which holds the name of the split that has the row. It is a [partition field](../../parquet/files/CONTEXT.md#the-stream) and the first part of the primary key, before `file` and `row`. It is text and never null (`src/config-table.ts`). Two cases follow from it (`src/hugging-face-dataset-source.test.ts`):

- A file in two splits has its rows in the stream once for each split.
- A column `split` of the files is another field, with the next free name, such as `split_1`.

_Avoid_: Split column (the files do not store it, and can have a column `split` of their own)

**Label names**:
The names of a class label, which is a feature whose values are numbers from 0. The field keeps the numbers, and the names go into its description as a [column comment](../../parquet/files/CONTEXT.md#the-stream), such as `0 is neg, 1 is pos.` ([ADR 0002](./docs/adr/0002-a-class-label-column-keeps-its-numbers-and-its-names-go-into-the-description.md)). For a class label in a list or a struct, the comment says which part it is about, such as `In each item, 0 is O, 1 is B-PER.` (`src/feature-comment.ts`).

The files of a config can disagree: two of them have the column, and give other names, or one gives names and the other gives none. The comment is then `Its files do not agree on what its values mean.`, with no names. A file that does not have the column does not count (`src/config-table.ts`, `src/hugging-face-dataset-source.test.ts`).

_Avoid_: Label values (the values are the numbers), categories, enum (the field accepts each number)

### What a reader of the database can know

**Coverage** (of a config stream):
What the source says in `extraction_coverage` of a config stream: a description and a `selection` (`coverage` in `src/hugging-face-dataset-source.ts`). [Coverage](../../../elt/CONTEXT.md) is a word of elt, for the configured scope of a pass. The `selection` has:

- `config`: the name of the config.
- `revision`: only for a cached dataset, the revision as the host asks for it. A branch stays a branch here, and is not the commit that the pass read. A downloaded folder and a written folder have no `revision`.
- `undeclared`: the undeclared files of the whole dataset, for each of the three forms. They are not only those of this config, and they come from the last read of the dataset that gave its streams.

_Avoid_: Completeness (a file in `undeclared` has its rows in no stream), commit (the coverage names none, unless the host asks for one)

### The words of the other glossaries

These docs use the words below as their own glossaries define them.

- Of the SDK, [where a dataset is](../../../sdks/hugging-face/dataset/CONTEXT.md#where-a-dataset-is): **Cached dataset**, **Downloaded folder** and **Written folder**, the three forms of a dataset.
- Of the SDK, [which files it has](../../../sdks/hugging-face/dataset/CONTEXT.md#which-files-it-has): **Revision**, **Commit** and **Listing**.
- Of the SDK, [what the files mean](../../../sdks/hugging-face/dataset/CONTEXT.md#what-the-files-mean): **Card**, **Config**, **Split** and **Feature**.
- Of the SDK, [what the files mean](../../../sdks/hugging-face/dataset/CONTEXT.md#what-the-files-mean): **Undeclared**. `extraction_coverage` lists the undeclared files.
- Of the SDK, [what a caller can get in place of the files](../../../sdks/hugging-face/dataset/CONTEXT.md#what-a-caller-can-get-in-place-of-the-files): **Refused**, **Incomplete** and **Unavailable**.
- Of the SDK of Parquet files, [the folder](../../../sdks/parquet/files/CONTEXT.md#the-folder): **Manifest**.
- Of the base, [the stream](../../parquet/files/CONTEXT.md#the-stream): **Table**, **Scan**, **Partition field** and **Column comment**.
- Of the base, [what a pass compares](../../parquet/files/CONTEXT.md#what-a-pass-compares): **Folder state** and **Replaced folder**.
