# sdk-hugging-face-dataset

A caller wants the files of a Hugging Face dataset that `hf download` put on this disk, and to know when they change. This SDK finds them. This glossary is not finished, as the package is not.

## Language

**Revision**:
A branch, a tag or a commit of a dataset. A `CachedDataset` resolves a branch or a tag again at each pass (`src/cached-dataset.ts`).

**Listing**:
The files of a dataset at one commit. For a dataset that `hf` downloaded, it is `trees/<commit>.json`, which `hf` writes before it brings the first file. For a folder that another program wrote, it is what the folder has (`src/dataset-listing.ts`).

**Config**:
A named table of a dataset, as the card names it. A dataset whose card names none has the one config `default`. A config is resolved, with its files, or refused, with its problems (`src/revision-config.ts`).

**Split**:
A named part of the rows of a config, such as `train`. One file can be in two splits, and it is then in the config once for each.

**Refused**:
Said of a config whose files are not known, or of a dataset whose card breaks a rule of its format. The error is `RefusedDatasetError`, and its `problem` says why.

**Undeclared**:
Said of a data file that no config names. Its rows are in no config.

**Missing**:
Said of a file that is in the listing and that the disk does not have at that commit. It is not downloaded yet, and it is not deleted.

**Unavailable**:
Said of a dataset whose listing cannot be read, so nothing says which files it has. The error is `DatasetUnavailableError`.

**Record**:
The `.metadata` file that `hf` writes for each file of a `--local-dir`, with its commit and the time (`src/local-downloads.ts`).
