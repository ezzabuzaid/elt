# A table says whether its list is a manifest or a scan, and the base guards every scan

Status: Accepted 2026-12-25 (backlog #10078).

Decision-makers: the elt session of #10078, from the review before the commit, its probes and the owner's rules.

A **table** is a set of Parquet files whose rows are one stream. `ParquetSource` is the base class: it asks each table for its list of files, and an incremental pass deletes the rows of each file that is not in the list. There are two kinds of list:

- A **manifest** names its files. The listing fails when a named file is away, so a file that the manifest does not name is not wanted any more.
- A **scan** gives the files that it found in a folder. A file that it did not find can be deleted, or it can be away with its disk.

The **folder state** in the STATE of a stream tells the two cases of a scan apart. It says which folders had the files of the last pass. Only a scan needs the comparison, but a scan can follow a manifest under the same stream name. An example is a host that puts a `GlobbedTable` in the place of a `ListedTable`.

In the draft of #10078, each table gave its own state, and a manifest gave `null`. The review before the commit loaded two rows from a manifest. Then it scanned the same folder, where a link now led to an empty folder. The pass wrote 0 rows, deleted 1 and gave no error. With a scan first, the same change was refused, and no row was deleted.

## Decision

The list of a table says its kind, and `ParquetSource` guards each scan and saves the folder state for both kinds.

- **The kind is in the type.** `list(options)` of `ParquetTable` gives a `TableFiles`: `{ kind: 'manifest', listing }` or `{ kind: 'scan', listing, found, wanted }` ([parquet-table.ts](../../src/parquet-table.ts)). `GlobbedTable` gives a scan, and `ListedTable` gives a manifest.
- **A scan gives what the guard needs.** `found` has the root, its folder identity and each attached folder, also one with no file of the table. `wanted` says what the scan looked for, such as its globs, for the error of a scan that found nothing.
- **The base compares.** A table does not get the saved state and does not return one. The base refuses a scan with `ParquetFolderUnavailableError` in two cases ([folder-state.ts](../../src/folder-state.ts)):
  - The scan has no file at all, in a discovery or in a pass with no STATE.
  - After the first STATE of an incremental copy, a root or an attached folder that had files is a replaced folder. Another root that has files only behind links counts as one when the last root had files of its own, outside its attached folders.
- **The base saves the folder state of a manifest too, and never refuses a manifest by it.** Thus the first scan after a manifest has a state to compare with, and `null` means only that there is no STATE yet.

## Considered Options

- **A table that opts in to the guard.** In the draft, each table returned its state, and only a comment told the author of a table that a scan must compare. A table that did not do it deleted rows with no error.
- **A `null` state for a manifest.** `null` then had two meanings: no STATE yet, and a table that compares nothing. The first scan after a manifest took the second for the first and compared nothing. The owner's rules refuse a value that means "does not apply" in a type that also has other cases.
- **An exported helper.** The draft exported `nextFolderState`, so that a table of another package could call the guard. The guard was then still a call that a table can leave out, and its state was public as `unknown`. The base makes the call now, so the package does not export the function.

## Consequences

- A new kind of table cannot forget the guard. It must say `manifest` or `scan`, and the type of a scan asks for `found` and `wanted`.
- **A table can give the wrong kind.** No type knows where a list came from. A table that scans a folder and says `manifest` has no guard.
- **Another root with fewer files is not refused.** When the new root has at least one file of its own, outside its attached folders, the rows of the missing files are deleted. A program that publishes by a swap of its folder does the same, and a refusal would stop it.
- **A full refresh compares nothing**, because elt saves no STATE for it. When a part of the folder is away, the destination keeps only the rows that the run found. The first pass of an incremental copy also has nothing to compare with: it loads the files that are there. In both, a scan with no file at all is refused.
- **A plain folder that becomes a link to an empty folder is not refused.** The folder state names only attached folders, so it does not know that the plain folder had files. If the root still has a file of its own, the rows of the plain folder are deleted with no error. This can occur in the first scan after a manifest, and also between two scans.
- **A scan of another root whose files are all behind links is refused** when the last root had files of its own, also when the host wants the change. The user has to clear the copy.

## Confirmation

The contract, the guard and their tests are in commit `53b28e314`. The Hugging Face source uses the contract in commit `b8e399914`: its [`WrittenConfigTable`](../../../../hugging-face/dataset/src/written-config-table.ts) gives a scan.

[src/parquet-source.test.ts](../../src/parquet-source.test.ts) has the case of the review and its opposite:

- "the first scan after a manifest deletes nothing for a linked folder that is away, and the rows of a link that is deleted". With `null` saved for a manifest, this test failed.
- "a pass reads the files that the manifest has then, also in another folder, and deletes the rows of the others". With a manifest compared as a scan is, this test failed.

[src/parquet-files-source.test.ts](../../src/parquet-files-source.test.ts) has the guard between two scans and the empty scan:

- "an empty folder in the place of one that a link leads to deletes nothing, and a link that is deleted takes its rows". With the comparison removed, this test failed.
- "a missing folder, and an empty folder in its place, fail and delete nothing, and the folder that comes back writes nothing". With the check for an empty scan removed from the discovery, this test failed.

[hugging-face-dataset-source.test.ts](../../../../hugging-face/dataset/src/hugging-face-dataset-source.test.ts) has a scan after a manifest in a real source: "a download that becomes a folder of its own deletes nothing for a linked folder that is away" and "a written folder in place of a cache deletes nothing when only a linked folder of it has files". With `null` saved for a manifest, both failed.

No test mounts a real disk below the root. In the mutation run before the commit, a guard that refuses only links, and not other devices, passed both suites (#10232).

A program ran these cases for this ADR, with the built packages and SQLite:

| What the second pass finds, after a first pass that loaded 2 rows      | Written | Deleted | Error                           |
| ---------------------------------------------------------------------- | ------- | ------- | ------------------------------- |
| A manifest first, then a scan where a link leads to an empty folder    | 0       | 0       | `ParquetFolderUnavailableError` |
| Another root with one of the two files                                 | 0       | 1       | none                            |
| A plain folder that is now a link to an empty folder, after a manifest | 0       | 1       | none                            |
| The same, after a scan                                                 | 0       | 1       | none                            |
| Another root, with both files behind a link                            | 0       | 0       | `ParquetFolderUnavailableError` |
| A full refresh, where a link leads to an empty folder (1 row stays)    | 1       | 0       | none                            |
