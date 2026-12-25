# The listing of the commit is the manifest, and a commit with no listing is unavailable

Status: Accepted 2026-12-25 (backlog #10078).

Decision-makers: the elt session of #10078, from the order of the writes in `hf` and from the completeness check of `hf` itself.

This package says which files a dataset on this disk has. A caller such as a pipeline deletes the rows of each file that the dataset does not have any more. So the package must tell a file that is not downloaded yet from a file that the author deleted.

The folder alone cannot tell them apart. `hf download` of a whole dataset writes in this order (huggingface_hub 2.7.0):

1. The listing file `trees/<commit>.json`, with every file of the commit ([line 301](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_snapshot_download.py#L301)).
2. The ref of the branch or the tag, such as `refs/main`, in the hub cache ([line 443](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_snapshot_download.py#L443)).
3. The files ([line 547](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_snapshot_download.py#L547)).

Thus `main` leads to a snapshot that is half full while a first download of a commit runs, and after such a download stopped. A `--local-dir` can also have too many files, because `hf` does not delete a file that a newer commit dropped.

The listing file has the answer, and `hf` uses it for the same question. When `hf` cannot ask the Hub, its function `_raise_if_incomplete_snapshot` compares the folder with the listing file, and fails when a file is not there ([lines 568 to 592](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_snapshot_download.py#L568-L592)).

The session wrote this decision in the design paper of the round, in the section "What I decided, and on what". Ezz approved the whole paper on 2026-12-25. The question was "Do I build the Hugging Face source as it is on paper, with its four recommended choices?", and their answer was "Go, as on paper (Recommended)". This decision is not one of the four choices, so their answer is not a choice on this split.

## Decision

The listing file of the commit is the **manifest** of a cached dataset and of a downloaded folder: it alone says which files the dataset has. When the commit has no listing file, the dataset is unavailable.

| Form                                                    | What says which files there are                                           | Its commit                                                                                |
| ------------------------------------------------------- | ------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------- |
| A cached dataset (`CachedDataset`)                      | `trees/<commit>.json` in the folder of the repository, beside `snapshots` | The revision when it is a commit, else the commit in the ref                              |
| A downloaded folder (`DatasetFolder` that `hf` filled)  | `.cache/huggingface/trees/<commit>.json`                                  | [ADR 0002](./0002-the-commit-of-a-local-dir-folder-is-the-commit-of-its-newest-record.md) |
| A written folder (`DatasetFolder` that a program wrote) | A scan of the folder. This decision does not apply to it                  | None: `commit` is `undefined`                                                             |

For a cached dataset and a downloaded folder, `list()` follows these rules:

- **A file of the listing file that the disk does not have at that commit is missing.** It is in `paths` and in `missing`. `list()` gives no error for it, and `locate` throws an `IncompleteDatasetError` when a caller asks for it.
- **A file of the folder that is not in the listing file is no part of the dataset.** It is not in `paths`.
- **A commit with no listing file rejects with a `DatasetUnavailableError`.** The package does not scan the folder in its place. The error has the `hf download` command, and its reason is ``nothing says which files the commit <commit> has: there is no listing "<path>". `hf` writes it when it downloads the whole dataset, and not for one file by its name``.
- **A listing file that is broken, or that has another `format_version` than 1, also rejects with a `DatasetUnavailableError`.**
- **A listing file with no snapshot folder is a download that has started.** Every file is missing, and the dataset is not unavailable.

A written folder has no commit, and no other list says which files belong to it. So the folder is its own truth: `list()` gives each file that the scan finds, except below `.git` and `.cache/huggingface`, and `missing` is always empty.

## Considered Options

- **Trust the folder.** During a download, the files that did not come yet would look deleted, and a caller would delete their rows. In a `--local-dir`, the rows of a file that the author deleted would stay.
- **Scan the folder only when the commit has no listing file.** `hf` does so when it cannot ask the Hub: its check does nothing with no listing file, and `hf` returns the folder as it is ([lines 581 to 586](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_snapshot_download.py#L581-L586)). But nothing then says that a file is not there. The folder can also have no card because the card was not downloaded, and a dataset with no card has other configs. One command repairs a commit with no listing file, so the error costs little.
- **Call a listing file with no snapshot folder unavailable.** The first code did this. But each first download of a commit into the hub cache passes through this state, and it ends without help. `@eltjs/source-hugging-face-dataset` calls an unavailable dataset a `config` failure, which a person must correct, and an incomplete one a `transient` failure, which a later try can pass ([`hugging-face-dataset-source.ts`](../../../../../sources/hugging-face/dataset/src/hugging-face-dataset-source.ts)).

## Consequences

- **A file that is not downloaded yet never looks deleted** in a cached dataset or a downloaded folder. A file that a new commit dropped is not in `paths` of that commit, so a caller can delete its rows.
- **A part of a dataset is enough for a caller that needs only that part.** `hf download --include` writes the listing file of the whole commit. The files that it did not bring are missing, and `select` throws an `IncompleteDatasetError` only for a selected config that has one of them.
- **A download of one file by its name is unavailable when the commit has no listing file yet.** For one name, `hf` calls another function, which writes no listing file ([`download.py`, lines 162 to 164](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/cli/download.py#L162-L164)). This is so also when that file is all that the caller wants. Use `--include` with the name, or download the whole dataset.
- **A complete snapshot with no listing file is unavailable too.** The package cannot know that it is complete. The command of the error makes `hf` write the listing file.
- **`hf` does not write a listing file again that it has and can read** ([line 285](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_snapshot_download.py#L285)). The files of a commit never change, so the text stays right. But the time of the listing file does not say which download was the last one. This matters only for a downloaded folder with two or more listing files and no record: `list()` takes the newest one, which can be of an earlier download. The error then names each commit and has a command for each.
- **The package reads a private file of `hf`.** When a newer `hf` writes another `format_version`, each commit with such a listing file is unavailable until this package knows the format.
- **The scan of a written folder cannot tell a deleted file from one that another program did not write yet.** `list()` gives no missing file there. It rejects when a link in the folder leads to nothing, when the folder itself is not there, or when the system does not let this process read a part. It does not reject when a disk is away and an empty folder is in its place: `paths` then lacks the files of that disk, and they look deleted.

## Confirmation

The code and its tests are in commit `b8e399914`: `listCommit` in [`hugging-face-dataset.ts`](../../src/hugging-face-dataset.ts), and the scan in [`written-files.ts`](../../src/written-files.ts).

The tests in [`cached-dataset.test.ts`](../../src/cached-dataset.test.ts):

| Test                                                                                        | What it proves                                                                              |
| ------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| "a file that is not downloaded yet is listed, and is an error to locate"                    | The file is in `paths` and in `missing`, and `locate` throws an `IncompleteDatasetError`    |
| "a listing with no snapshot folder yet has every file missing"                              | A started download is incomplete, and not unavailable                                       |
| "a half download stops only a selection of the config that it has not brought"              | `select` looks only at the files of the selected configs                                    |
| "a file whose bytes are gone is missing"                                                    | A link that leads to nothing is no file                                                     |
| "a new commit keeps the bytes of an unchanged file and drops a deleted one"                 | The paths are those of the listing file of the commit                                       |
| "a cache without … is unavailable, and the error has the command" (7 cases)                 | Three of the cases are no listing file, a broken one, and one with another `format_version` |
| "a cache with only a ref is unavailable, and the error says that the commit has no listing" | The reason and the command of the error                                                     |

The tests in [`dataset-folder.test.ts`](../../src/dataset-folder.test.ts):

| Test                                                                                                  | What it proves                                                              |
| ----------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| "a file that the newest commit dropped is no part of the dataset"                                     | A file that is only in the folder is not in `paths`                         |
| "a --local-dir with a listing and no record has every file missing"                                   | A started download is incomplete, also when a file is in the folder         |
| "a --local-dir with a record and no listing, as after the download of one file, is unavailable"       | A downloaded folder is never scanned in place of its listing file           |
| "the error for a --local-dir with two listings and no record has both commits and a command for each" | The newest listing file is taken, and the error does not hide the other one |
| "a folder that a program wrote has every file in it, also through links"                              | A written folder has no commit, and nothing is missing                      |
| "a folder that has a link to nothing is unavailable"                                                  | The scan does not leave out the files behind the link                       |

A mutation is a small break of the code that a test must catch. Each of these was caught:

| Mutation of `listCommit` or `CachedDataset`             | Caught by                                                              |
| ------------------------------------------------------- | ---------------------------------------------------------------------- |
| The paths come from the folder and not from the listing | 15 tests                                                               |
| `missing` is always empty                               | 12 tests, one of them "a file that is not downloaded yet is listed, …" |
| The `format_version` is not checked                     | The case of another format in "a cache without … is unavailable, …"    |
| A cached dataset needs its snapshot folder              | 2 tests                                                                |

Runs of the real `hf` 2.7.0 on 2026-12-25:

- **The listing file comes before the first record.** In 5 of 5 downloads of `trl-internal-testing/zen` into a `--local-dir`, the folder had 0 records at the moment when the listing file appeared.
- **One name writes no listing file, and `--include` writes one.** `hf download openai/openai_humaneval README.md` into an empty cache left the ref and the snapshot, and `list()` rejected with the `DatasetUnavailableError` above. The command of the error then brought the dataset, with nothing missing. `--include README.md` into another empty cache wrote the listing file: `list()` gave 3 paths with 2 missing. Two names in one command also wrote the listing file.
- **A repeated download keeps the listing file.** After the run with `--include`, a download of the whole dataset did not change the time of the listing file.
- **The state is real.** 6 of the 19 dataset snapshots in the hub cache of the development machine had no listing file. One of them, of `interfaze-ai/sob`, has one data file and no `README.md`, so nothing in the cache says whether that dataset has a card.
