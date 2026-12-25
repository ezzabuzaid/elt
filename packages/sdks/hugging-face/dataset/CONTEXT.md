# sdk-hugging-face-dataset

A caller wants the files of a Hugging Face dataset that is on this disk, and wants to know when they change. This SDK finds the dataset, says which files it has, and gives the Parquet files of each split of each config. It asks no network. The rules that turn a card into configs, and the words for them, are in the [glossary of `@zukhruf/hugging-face`](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/hugging-face/CONTEXT.md).

## Language

### Where a dataset is

**Hub cache**:
The folder where `hf download` keeps repositories when it gets no `--local-dir`, by default `~/.cache/huggingface/hub` ([`HF_HUB_CACHE`](https://huggingface.co/docs/huggingface_hub/package_reference/environment_variables)). It is the option `cache` of a `CachedDataset` (`src/cached-dataset.ts`).
_Avoid_: `HF_HOME` (by default the folder above the hub cache)

**Cached dataset**:
A dataset in a hub cache, at one revision. The class is `CachedDataset` (`src/cached-dataset.ts`).
_Avoid_: Local dataset (each of the three forms is on this disk)

**Downloaded folder**:
A folder that `hf download --local-dir` filled. A `DatasetFolder` knows it by a `download` or a `trees` in its `.cache/huggingface` (`src/local-downloads.ts`).
_Avoid_: Local dataset

**Written folder**:
A folder that a program wrote, with no `download` and no `trees` in its `.cache/huggingface`. A `DatasetFolder` scans it and gives a `WrittenListing` (`src/dataset-folder.ts`, `src/written-listing.ts`). That listing has the identity of the root, and each [attached folder](../../parquet/files/CONTEXT.md) below it, also one with no files.
_Avoid_: Local dataset, custom folder

### Which files it has

**Revision**:
A branch, a tag or a commit, as the caller asks a `CachedDataset` for it. Each pass resolves a branch or a tag again (`src/cached-dataset.test.ts`). A `DatasetRevision` is what `read()` gives: the listing, the card and the configs of one pass (`src/dataset-revision.ts`).
_Avoid_: Version (the word for what the gauge reads)

**Commit**:
One state of the repository of a dataset, named by 40 hexadecimal digits (`src/commit.ts`). For a cached dataset, it is the one that the revision leads to. For a downloaded folder, it is the one of the newest record, or of the newest listing when there is no record, and a written folder has none (`src/local-downloads.ts`, `src/written-listing.ts`).
_Avoid_: SHA

**Snapshot**:
The folder `snapshots/<commit>` of a dataset in a hub cache. Its entries are links to the bytes, unless [`HF_HUB_DISABLE_SYMLINKS`](https://huggingface.co/docs/huggingface_hub/package_reference/environment_variables) is set. It can lack files that the commit has, so it does not say which files those are (`src/cached-dataset.test.ts`).
_Avoid_: Checkout, copy

**Listing**:
The files of a dataset at one moment, as a `DatasetListing` (`src/dataset-listing.ts`). Where it comes from depends on the form:

- For a cached dataset and a downloaded folder, it comes from the listing file `trees/<commit>.json`. `hf` writes that file for a whole download, one with `--include` and one of two or more files by name, and not when it gets one file by its name (`src/local-downloads.ts`, `src/hugging-face-dataset.ts`).
- For a written folder, it is a scan, which goes through links. It leaves out each `.git` and each `.cache/huggingface` (`src/written-files.ts`).

_Avoid_: Index, inventory

**Record**:
The `.metadata` file that `hf` writes for a file of a downloaded folder, below `.cache/huggingface/download`. It has the commit, the etag and the time, and the SDK reads the commit and the time (`src/local-downloads.ts`).
_Avoid_: Receipt, log entry (`hf` writes the record again for another commit, so it has no history)

**Missing**:
Said of a file of the listing that the disk does not have at that commit. In a downloaded folder, a file with no record of that commit is missing too, although older bytes can be there (`src/dataset-folder.test.ts`). `missing` of a listing names them, and it is always empty for a written folder (`src/written-listing.ts`).
_Avoid_: Pending (it can be that no download runs), lost

### What the files mean

**Card**:
The `README.md` of a dataset, whose YAML at the top says which files each config has. When there is a `.huggingface.yaml`, its top-level keys replace those of the card. `read()` gives the two texts as `readme` and `standaloneYaml` (`src/dataset-revision.ts`).
_Avoid_: Model card, description

**Config**:
A named table of a dataset. A dataset whose card names none has the one config `default`. A config is a `ResolvedConfig` with its files or a `RefusedConfig` with its problems (`src/revision-config.ts`).
_Avoid_: Subset ([the word of the Hub](https://huggingface.co/docs/hub/datasets-manual-configuration))

**Split**:
A named part of the rows of a config, such as `train`. Each file of a config has its split in `partition`. A file in two splits is in the config once for each (`src/revision-config.ts`, `src/dataset-revision.test.ts`).
_Avoid_: Fold, slice

**Shard set**:
The files `<name>-NNNNN-of-NNNNN<suffix>` with one name, one count and one suffix, in one folder. The hash that an older `datasets` put after the count does not matter (`src/shard-sets.ts`). Only in a written folder is a config refused for a set that is not whole, with the problem `missing-shard`, since the listing file of a commit names every shard (`src/dataset-revision.ts`).
_Avoid_: Chunks, part files

**Left over**:
Said of a file to which the search by names gives no split. That search finds the files of a config with no `data_files`, below its `data_dir`, which can be a glob, or the root. What follows depends on the format (`src/placed-files.ts`, `src/dataset-revision.test.ts`):

- A Parquet file that the search looks at refuses the config, with the problem `unplaced-files`.
- A Parquet file can be **passed over** by its name: a hidden one, one in a folder that starts with `__`, or one with capitals in its suffix, as the rules of `@zukhruf/hugging-face` have it. In a dataset with no card, it refuses the one config `default`, with the same problem. [ADR 0003](./docs/adr/0003-a-left-over-parquet-file-refuses-a-config-with-no-data-files-and-a-left-over-file-of-another-format-is-only-reported.md) says which configs of a card it refuses.
- A file of another format refuses nothing.

_Avoid_: Orphan (another config can have the file)

**Undeclared**:
Said of a file in `undeclared` of a `DatasetRevision`. No resolved config has it, and it is one of these (`src/placed-files.ts`, `src/dataset-revision.test.ts`):

- a data file that the card gives to no config;
- a file that is left over, also when it refuses its config;
- a data file of another format that has a split in a dataset with no configs in its card, when `datasets` reads only the Parquet files of each split (`src/inferred-format.ts`);
- a Parquet file that is passed over (see **Left over**), also when it refuses no config.

The list does not have every file whose rows no config gives. For example, the files of a config with the problem `not-parquet` or `mixed-formats` are in that config, and not in the list.

_Avoid_: Unused, ignored (the SDK names the file)

**Feature**:
What `datasets` says of a column, or of a part of one, such as an image or the names of a class label. `parseDatasetFeatures` reads the features from the entry `huggingface` in the footer of a Parquet file, as `DatasetFeature` values. They only describe: the file itself gives the types (`src/dataset-features.ts`).
_Avoid_: Schema

### What a caller can get in place of the files

**Refused**:
Said of a config whose files are not known or cannot be read, and of a dataset for which the SDK throws a `RefusedDatasetError`. `read()` throws it for a card that breaks a rule of its format. `select()` throws it for a selected config that is refused or is not there (`src/dataset-revision.ts`, `src/refused-dataset-error.ts`).
_Avoid_: Invalid, failed

**Incomplete**:
Said of a dataset for which the SDK throws an `IncompleteDatasetError` (`src/incomplete-dataset-error.ts`). There are two causes:

- A file that the caller wants is missing: one that it gives to `locate()`, one of a config that it selects, or a card file that `read()` needs.
- `README.md` or `.huggingface.yaml` changed during `read()`. This can happen in a written folder too (`src/dataset-folder.test.ts`).

`list()` does not throw it, and gives the files in `missing`.

_Avoid_: Partial

**Unavailable**:
Said of a dataset for which the SDK throws a `DatasetUnavailableError`: nothing says which files it has, so nothing says that a file is gone (`src/dataset-unavailable-error.ts`). Some of the causes are:

- In a cached dataset, the hub cache, the ref or the listing file is not there, or the ref has no commit.
- In a downloaded folder, the commit of the newest record has no listing file, such as after a download of one file by its name.
- In both of these, the listing file is broken or has a format that the SDK does not know.
- The `.cache/huggingface` of a folder has a `download` or a `trees`, but no record and no listing file.
- The folder of a `DatasetFolder` is away, or a link in a written folder leads to nothing.
- The path of a `DatasetFolder` is a link that leads into a snapshot. The error names `CachedDataset`.
- The system does not let this process read what it needs (`src/dataset-disk.ts`).

_Avoid_: Offline (the SDK asks no network), not found (only one of the causes)

### What tells of a change

**Version**:
The value of the gauge `HuggingFaceDatasetVersion`: the commit, the missing files, and the stamp of each file of the listing. To read it, the SDK opens no data file. An incomplete dataset has a version, and the version of an unavailable dataset is `undefined` (`src/hugging-face-dataset-version.ts`, `src/cached-dataset.test.ts`).
_Avoid_: Fingerprint, checksum (a stamp does not cover the bytes)
