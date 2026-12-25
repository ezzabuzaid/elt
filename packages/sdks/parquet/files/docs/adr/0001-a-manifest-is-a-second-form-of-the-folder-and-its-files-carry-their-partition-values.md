# A manifest is a second form of the folder, and its files carry their partition values

Status: Accepted 2026-12-25 (backlog #10078).

Decision-makers: Ezz, who approved the API on paper of the round, with the manifest and the partition values of its files, on 2026-12-25 ("Go, as on paper"), and the elt session of #10078 for the rest, from the leaders it read and the owner's rules. The rest is the `id`, the sorted keys and the `MissingListedFileError`.

A `ParquetFolder` took globs, and a listing had each file that a glob matches. For some sets of files that is the wrong question, because another list says which files belong to the set. `hf download` writes the list of the files of a commit before it brings the files (huggingface_hub 2.7.0, [line 301](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_snapshot_download.py#L301), then [line 547](https://github.com/huggingface/huggingface_hub/blob/v2.7.0/src/huggingface_hub/_snapshot_download.py#L547)). A table format such as Delta Lake keeps the list of its files in a log. Globs cannot read such a set correctly:

- **A file can be on the disk and not in the set.** A glob matches a stale file too, and its rows are loaded.
- **A file can be in the set and not on the disk yet.** A glob does not find it and gives no error. A caller deletes the rows of each file that a listing lacks.
- **A partition value can be in the list and not in the path.** For example, a dataset can name one file in two splits. A path has one text, so it cannot give two values for `split`.

The question put to Ezz was "Do I build the Hugging Face source as it is on paper, with its four recommended choices?". His answer was "Go, as on paper". The paper had three parts of this decision: the list `files` in place of the globs, with the path and the partition values of each file; an error for a listed file that is not there; and one path listed twice with other values. The elt session decided the rest: the sorted keys, the partition values in the id and the fingerprint of a globbed file, and the error class of a missing listed file.

## Decision

A manifest is a second form of `ParquetFolder`, and not a second class. The options have `root` and one of two fields: `globs`, or the manifest `files`. The type refuses both together.

```ts
interface ListedParquetFile {
  readonly path: string;
  readonly partition: Readonly<Record<string, string>>;
}
```

The two forms differ in this:

| Question                             | Globs                                                  | A manifest                                        |
| ------------------------------------ | ------------------------------------------------------ | ------------------------------------------------- |
| Which files does the listing have?   | Each file that a glob matches, once                    | Exactly the entries of the manifest               |
| In which order?                      | The byte order of the paths                            | The order of the manifest                         |
| Where do partition values come from? | The folder names `key=value`                           | Only the entry. The folder names give none        |
| Can a partition value be null?       | Yes, for `__HIVE_DEFAULT_PARTITION__`                  | No, it is always text                             |
| In which order is `partitionKeys`?   | The order of the path                                  | Sorted                                            |
| What does a missing file mean?       | The listing lacks it, and a caller takes it as deleted | The listing fails with a `MissingListedFileError` |

For a manifest, these rules hold too:

- **A listed path is the text of a name.** In `a[1]{b}.parquet`, the brackets and the braces are characters of the name.
- **Each file has the same partition keys.** The order in which an entry writes them is free. A manifest whose files have different keys is refused with a `TypeError`.
- **One path can be there more than once, each time with other partition values.** Each entry is a file of its own. The same path with the same values twice is refused with a `TypeError`.
- **`MissingListedFileError` is a subclass of `ParquetFolderUnavailableError`.** So a caller that waits for a download can tell a missing file from a root that is not there, and a caller that does not care handles one class.

For both forms, one rule says which file it is. The `id` of a file is its path, then `:["key","value"]` for each partition value, with the keys sorted. The fingerprint of a file ends with the same text. A file with no partition values has its path alone as its `id`. For example, the file `split=dev/side=left/a.parquet` with these two values has this `id` in both forms:

```
split=dev/side=left/a.parquet:["side","left"]:["split","dev"]
```

The partition values are in the fingerprint because each row of the file has them. When a manifest moves a file to another split, nothing writes the file, but its rows change.

## Considered Options

- **A second class that reads a manifest.** Both forms give the same `ParquetListing`, with the same united columns, attached folders and check for a replaced root. `ParquetFolderVersion` takes a `ParquetFolder`. A second class would repeat this surface, and each function that takes a folder would have to accept both classes. The forms differ only in how they select files, and an internal interface with two implementations holds that difference ([`file-selection.ts`](../../src/file-selection.ts)).
- **Partition values from the folder names, also for a manifest.** One path could then not be in two splits, and a set with no `key=value` folders could have no values. With both sources of values, a folder name and an entry could give two values for one key.
- **Globs that name each file.** A listed path is the text of a name and not a glob, so a caller would have to write each special character of a name in brackets. A glob that matches nothing gives no error, so a file that is not there yet would be left out. A glob also has no place for the partition values.
- **The path alone as the `id`.** One path with two partition values would be two files with one `id`. `byFile` of `columns()` would keep only one of them.
- **The partition keys in the order in which the manifest writes them.** That order says nothing. A manifest that is written again with its keys in another order would give other ids and other fingerprints, and a caller would load each file again.
- **A missing listed file is left out of the listing.** A caller would delete its rows while a download runs.

## Consequences

- **A globbed file with partition values got another fingerprint, so a caller loads it again once.** The fingerprint now ends with text such as `:["year","2024"]`. Stored data is disposable in elt ([AGENTS.md](../../../../../../AGENTS.md)), so nothing converts the old values. A globbed file with no partition values kept its fingerprint.
- **The same file with the same partition values has one `id` and one fingerprint in both forms.** But a source can use `partitionKeys` too. `source-parquet-files` hashes the names of the partition keys, in the order of the listing, into the fingerprint of the rows ([`stream-fields.ts`](../../../../../sources/parquet/files/src/stream-fields.ts)). Thus a set that a host moves from globs to a manifest loads again once when the order of its path is not the sorted order.
- **`byFile` of `columns()` has the `id` as its key.** Before, the key was the path. For a file with no partition values, the two are the same.
- **The public property `globs` of `ParquetFolder` is gone.** It has no meaning for a manifest.
- **A caller decides what a missing listed file means.** `source-hugging-face-dataset` calls `MissingListedFileError` `transient`, because a later try can find the file ([`hugging-face-dataset-source.ts`](../../../../../sources/hugging-face/dataset/src/hugging-face-dataset-source.ts)).
- **When the root or an attached folder was replaced during the listing, a `ParquetFolderUnavailableError` takes the place of the `MissingListedFileError`.** The files can then be away with their folder. [ADR 0002](./0002-the-walk-through-links-is-exported-and-each-listing-makes-its-own.md) has that check and its limit.
- **A listed path with a link that leads to nothing also gives the parent class,** and not a `MissingListedFileError`.
- **A manifest cannot give a null partition value.** Delta Lake can: it reads an empty string as null ([PROTOCOL.md, line 2741](https://github.com/delta-io/delta/blob/cae6a9e54cb02c63e2d8492a3b4e10bfe27ce145/PROTOCOL.md?plain=1#L2741)). Here an empty string stays an empty string.
- **Only the type refuses globs beside a manifest.** A caller in JavaScript that gives both gets the globs, with no error.

## Confirmation

The code and its tests are in commit `53b28e314`. The suite of the package passed 312 of 312 tests before that commit.

The tests in [`manifest.test.ts`](../../src/manifest.test.ts):

| Test                                                                                                                         | What it proves                                                                                 |
| ---------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| "a manifest lists its files in its order, and no other file of the folder"                                                   | A stale file is not in the listing. With no partition values the `id` is the path              |
| "a listed path is the text of a name, also of a link"                                                                        | `a[1]{b}.parquet` is one name, and a link to a file is followed                                |
| "a listing fails when nothing is at a listed path, and names it", and the same for a folder and a link that leads to nothing | The error is a `ParquetFolderUnavailableError`                                                 |
| "a listed file that is not there is another error than a root that is not there"                                             | Only the missing file gives a `MissingListedFileError`                                         |
| "the partition of a listed file is its constant columns, and its folder names give none"                                     | `year=2024` gives no key, and `partitionKeys` is sorted                                        |
| "a path that is listed with two partitions is two files, with two fingerprints"                                              | Two ids, two fingerprints and two entries of `byFile`                                          |
| "a listed file has another fingerprint for another partition, and the same one in a copy of the folder"                      | A move to another split is a change. A copy that keeps the time is not                         |
| "a manifest that writes its partition keys in another order lists the same files"                                            | The ids, the fingerprints and `partitionKeys` stay                                             |
| "a manifest whose files have the same partition keys in different orders is accepted"                                        | The refusal compares the set of keys, and not their order                                      |
| "the id of a globbed file has its partition keys sorted, and the listing has them in the order of the path"                  | The `id` above, equal in both forms, with the fingerprint                                      |
| "a manifest with … is refused" (8 cases)                                                                                     | Five spellings of a path, a key too few, a key too many, and a path twice with the same values |
| "the type of the options refuses globs beside a manifest"                                                                    | The type checker refuses both together                                                         |

In [`linked-file-system.test.ts`](../../src/linked-file-system.test.ts), "a listed file that went away with the root is not reported as the only thing missing", and the same test for the folder that a link leads to, prove that the error of a replaced folder comes first.

A mutation is a small break of the code that a test must catch. These mutations of the partition keys ran against `manifest.test.ts`, and each one was caught:

| Mutation                                                           | Caught by                                     |
| ------------------------------------------------------------------ | --------------------------------------------- |
| The keys are not sorted in the text for the id and the fingerprint | The test of the `id` of a globbed file        |
| The keys of the manifest are not sorted                            | 5 tests                                       |
| The keys of one entry are not sorted, or are sorted in reverse     | The same 5 tests                              |
| Other partition keys are not refused                               | The cases of a key too few and a key too many |
| The partition values are not in the id and the fingerprint         | 4 tests, 2 of them by a concrete `id`         |

The leaders:

- **Delta Lake keeps the partition values in its log, for each file.** The field `partitionValues` of a file is "A map from partition column to value for this logical file" ([PROTOCOL.md, line 575](https://github.com/delta-io/delta/blob/cae6a9e54cb02c63e2d8492a3b4e10bfe27ce145/PROTOCOL.md?plain=1#L575)). Folders named `part1=value1` are only a convention there: "Actual partition values for a file must be read from the transaction log." ([lines 195 to 197](https://github.com/delta-io/delta/blob/cae6a9e54cb02c63e2d8492a3b4e10bfe27ce145/PROTOCOL.md?plain=1#L195-L197)).
- **DuckDB takes a list of files and fails for one that is not there.** In DuckDB 2.0.1, `read_parquet(['a.parquet','gone.parquet'])` with only `a.parquet` on the disk gives `IO Error: No files found that match the pattern "gone.parquet"`.
