# The commit of a `--local-dir` folder is the commit of its newest record

Status: Accepted 2026-12-25 (backlog #10078).

Decision-makers: the elt session of #10078. It recommended the rule in the paper of the round, and it made the later rulings from a review and from live runs of `hf` 2.7.0. Ezz approved the whole paper on 2026-12-25 ("Go, as on paper (Recommended)"). That answer is not a choice on this rule.

This record is about a downloaded folder: a `DatasetFolder` that `hf download --local-dir` filled. A reader must know which commit such a folder has, because the listing of that commit says which files are in the dataset ([ADR 0001](./0001-the-listing-of-the-commit-is-the-manifest-and-a-commit-with-no-listing-is-unavailable.md)). No file in the folder says "this is the commit". These are the facts, for `hf` 2.7.0:

- **`hf` writes a record for each file that it brings.** The record is `.cache/huggingface/download/<path>.metadata`. It has the commit, the etag and the time of the record ([`_local_folder.py`, line 447](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_local_folder.py#L447)).
- **A download of another commit writes the record of an unchanged file again.** The bytes stay, and the record gets the new commit ([`file_download.py`, line 1464](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/file_download.py#L1464)).
- **A download of a commit leaves a file alone when it is on the disk, has a record of that commit, and was not changed after that record** ([`file_download.py`, lines 1362 to 1367](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/file_download.py#L1362-L1367), and [`_local_folder.py`, lines 336 to 346](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_local_folder.py#L336-L346)). `hf` then writes no record. With `--force-download` it writes one.
- **`hf` leaves a file that a newer commit dropped in the folder.** In a folder of the dataset mbpp, `mbpp.py` stayed on the disk and was not in the listing of the newer commit.
- **`hf` does not write a valid listing again** ([`_snapshot_download.py`, line 285](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_snapshot_download.py#L285)). So the newest listing can be of an earlier download than the last one.

## Decision

The commit of a downloaded folder is the commit in the record with the newest time. The files of the dataset are those of the listing of that commit. The time is the one in the text of the record, not the time of a file on the disk.

A file of the listing is missing when its record is of another commit, when it has no record that can be read, or when its bytes are not there. Its bytes can be those of the commit before.

When the folder has no record, the listings decide:

| Records | Listings    | Commit                                       | What `list` gives                                     |
| ------- | ----------- | -------------------------------------------- | ----------------------------------------------------- |
| Some    | Any number  | The one of the newest record                 | The files of its listing, with the missing ones       |
| None    | One         | The one of the listing                       | Each file is missing: the download has only started   |
| None    | Two or more | The one of the listing that was written last | Each file is missing, and the error names all commits |
| None    | None        | None                                         | It throws a `DatasetUnavailableError`                 |

A listing that the rule needs and that is not there, or that is broken, also gives a `DatasetUnavailableError`.

With two or more listings and no record, nothing says which commit the last download was of. So the `IncompleteDatasetError` names each commit and has a command for each one.

When there is a record, the error for a missing file or for a missing listing names the commit of the newest record. Its command has `--revision` with that commit. The error also has the way back to another commit:

```
To go back to another commit, put it in place of COMMIT: run the command with `--revision COMMIT --force-download` instead, or delete the records of <the commit of the newest record> and run it with `--revision COMMIT`
```

[ADR 0004](./0004-the-repair-command-of-a-local-dir-folder-has-a-placeholder-since-nothing-that-hf-writes-there-names-the-dataset.md) says why the command has a placeholder for the name of the dataset.

## Considered Options

- **Take each file that is in the folder.** `hf` leaves a file that a newer commit dropped, so its rows would stay.
- **Compare the time of each file with the time of its record, as `hf` does** ([`_local_folder.py`, line 340](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_local_folder.py#L340)). It would find a file that is newer than its record. But in a folder that somebody copied without the times of its files, each file would then be missing.
- **With no record, name only the commit of the newest listing.** Start and stop a download of A, then one of B, then one of A again, all before the first record. The newest listing is then the one of B. The error would tell the reader to complete B, but the last download was of A.
- **A command with no `--revision`.** `hf` then takes `main`. In a folder that had all of `main` and one file of an older commit, that command ended with exit code 0, wrote no record, and the same error came back.

## Consequences

**One file of another commit moves the whole folder to that commit.** For example, a folder has all of commit A, and somebody downloads one file of commit B:

- **With `--include`,** `hf` writes the listing of B. The folder is then at B, and each other file is missing until a download of B brings it or writes its record.
- **By its name,** `hf` writes no listing. When the folder has no listing of B from an earlier download, `list` throws a `DatasetUnavailableError`.

A full download of B repairs both.

**`hf download --revision A` alone does not always go back to A.** It depends on the file of B:

| The one file of B    | What `hf download --revision A` does                                                                                               | The folder after it |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------- | ------------------- |
| A has a file there   | The record of that file is of B, so `hf` writes a record of A, and brings the bytes of A when they are different                   | At A                |
| Only B has that file | When each file of A is on the disk and was not changed after its record of A, `hf` writes no record. The one of B stays the newest | Still at B          |

So the error gives the two ways that work in the second case too: `--force-download`, which writes the records of A again, or to delete the records of B first.

**A pass can read new bytes under the old commit for a short time.** This is an accepted window. `hf` replaces a file ([`file_download.py`, line 1538](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/file_download.py#L1538)) before it writes its record ([line 1551](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/file_download.py#L1551)). Until the first record of B is there, the folder is at A, and a file that `hf` replaced already counts as a file of A. After that record the folder is at B, and a replaced file with its old record is missing. A pass after a whole download of B reads B. If the download stops inside the window, the folder stays so until the next download.

**A file that another program changes in place keeps its record, so `list` does not call it missing.** The file times would show it, and this package does not compare them with the record.

**The rule trusts the clock of the machine that downloads.** `hf` takes the time of a record from it. If the clock goes back between two downloads, the older download can have the newest record.

## Confirmation

The code and its tests are in commit `b8e399914`. The rule is in [`local-downloads.ts`](../../src/local-downloads.ts), and the texts of the errors are in [`dataset-origin.ts`](../../src/dataset-origin.ts). The suite of the package passed 150 of 150 tests before that commit.

The tests in [`dataset-folder.test.ts`](../../src/dataset-folder.test.ts):

| Test                                                                                                             | What it proves                                                                                     |
| ---------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| "the commit is the one of the newest record"                                                                     | A download can go back to an older commit                                                          |
| "a file that the newest commit dropped is no part of the dataset"                                                | A stale file on the disk is not in the listing                                                     |
| "a file of a --local-dir that … is missing" (4 cases)                                                            | A record of the commit before, no record, a record that `hf` writes now, and a record and no bytes |
| "the error for a newest record … has its commit and the way back" (2 cases)                                      | Both errors have the commit, the command with `--revision`, and the way back                       |
| "a --local-dir with a listing and no record has every file missing"                                              | A started download is incomplete, and not unavailable                                              |
| "a --local-dir with two listings and no record is of the listing that was written last, the … by name" (2 cases) | The time of the listing decides, not its name                                                      |
| "the error for a --local-dir with two listings and no record has both commits and a command for each"            | The error does not tell one commit as the fact                                                     |
| "a --local-dir with a record and no listing, as after the download of one file, is unavailable"                  | A download by name gives no listing                                                                |
| "a folder of `hf` with no listing and no record is unavailable, and the error names it"                          | The last row of the first table                                                                    |

**Mutations.** Two rounds changed the code in memory and ran the suite of the package. The suite failed for 13 of 13 mutants, then for 9 of 9. Among them were: a command with no revision, the listings sorted by name, and an error that names only the newest commit.

**Live runs with `hf` 2.7.0 on 2026-12-25.** For the datasets `trl-internal-testing/zen` (commit A with 28 files, commit B with 30) and `openai/openai_humaneval`:

- The same commit twice changed no record. Then a download of B gave each of the 30 files a record of B, also the files that did not change.
- After one file that only B has, `--revision A` changed no record, and the newest one was still of B. After one file that both have with other bytes, `--revision A` brought the bytes of A back, and the package read A with 0 missing files.
- After one file that only B has, each of the two ways back gave A with 28 files and 0 missing.
- A full download of B repaired the folder in both cases.
- In 5 of 5 downloads that were stopped when the listing appeared, there was no record at that moment.

**A probe of the built package on folders made by hand** gave the two states of the window: at A with nothing missing before the first record of B, and at B with the other replaced file missing after it. It also gave nothing missing for a file that was changed after its record.

**Not run:** a pipeline pass while a real download runs, two real downloads that both stop before the first record, and a clock that goes back.
