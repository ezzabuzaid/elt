# @eltjs/sdk-hugging-face-dataset

This package finds a Hugging Face dataset that `hf download` put on this disk: the commit, the files of that commit, the files of each split of each config, and a gauge that says when one of them changed. It reads the hub cache (`CachedDataset`) and a plain folder (`DatasetFolder`). It uses no network.

`read()` gives a `DatasetRevision`. Its `configs` are resolved or refused, by the rules of [`@zukhruf/hugging-face`](https://github.com/JanuaryLabs/zukhruf/tree/main/packages/hugging-face), but for one: when the names of the files give the splits, each Parquet file that is left out refuses the config, also one that `datasets` passes over by its name, and a file of another format refuses nothing. Its `undeclared` has the files that are left out. Its `select()` gives the files of the configs that a `ConfigSelection` names, or of every config. It throws a `RefusedDatasetError` when one of them is refused, and an `IncompleteDatasetError` when a file of one of them is not on the disk yet. The other configs stop nothing.

A config with a file that is no Parquet is refused, with the kind `not-parquet`: the last suffix of its name is not `.parquet`, `.geoparquet` or `.gpq`, in any letter case.

The package is private and not finished.

The words have one meaning each. See the glossary in [CONTEXT.md](./CONTEXT.md).
