# The walk through links is exported, and each listing makes its own

Status: Accepted 2026-12-25 (backlog #10078).

Decision-makers: the elt session of #10078, from the review before the commit, its probes and the owner's lint rule.

A `ParquetFolder` lists its files through symbolic links. A **walk** does this: it reads the folders of one listing, and it keeps the answers of the disk about these folders. It does not keep an answer about a file: `isFile` asks the disk about the file each time. At the end of the listing, a check compares the root and the attached folders with what they were. If another folder took the place of one of them, the files that the listing did not find can be in the other folder. A caller that trusts such a listing deletes the rows of files that still exist.

Until #10078, only `ParquetFolder` used the walk. Then the Hugging Face SDK also needed it. Its [`WrittenFiles`](../../../../hugging-face/dataset/src/written-files.ts) lists every file of a folder that a program wrote. Some of these names start with a dot, such as `.huggingface.yaml`, and `*` and `**` of a glob do not match them.

## Decision

The package exports `LinkedFileSystem`, and each call of its `atOneMoment(read)` makes a new walk.

- **The class is only the folder.** `new LinkedFileSystem(root, signal)` holds the root and the signal, and no answer of the disk. It refuses a root that is not absolute or that has a `..` part, as `ParquetFolder` does.
- **The walk exists for one listing.** `atOneMoment` gives the walk to `read` as a `LinkedWalk`, which has `root`, `readDir` and `isFile`, and the other methods of `FileSystem` of `@zukhruf/fs`. The class of the walk, `DiskWalk`, is private to [its module](../../src/linked-file-system.ts). Thus a caller that keeps a `LinkedFileSystem` does not get the answers of an earlier listing.
- **The check is part of the call.** `atOneMoment` gives the identity of the root, the attached folders and what `read` found. It checks the folders also when `read` fails, and the error of the check replaces the error of `read`.

`ParquetFolder` uses the same class, for globs and for a manifest.

## Considered Options

- **A walk of its own in the Hugging Face SDK.** That SDK had one while #10078 was built. It was a second copy of the same knowledge, so each fix had to go in two places. The exported class replaced it before the commit.
- **A `ParquetFolder` with globs.** A glob matches a name that starts with a dot only when the glob has that dot. `**/{.,}*` finds `.huggingface.yaml`, but it does not go into a folder such as `.d`. Each level of such folders needs one more glob. These globs also go into `.git`, where a link that leads to nothing fails the listing. `WrittenFiles` leaves `.git` out.
- **The exported class as the walk itself.** This was the first draft, and the review before the commit found two faults. A second `atOneMoment` on the same object gave the entries of the first one: a deleted file was found, and a new file was not. The class also accepted a relative root, which `ParquetFolder` refuses.
- **A static `atOneMoment(root, signal, read)` with a private constructor.** The review proposed it, and it also makes a new walk for each call. The owner's lint rule `zukhruf/no-static-method` reports it: the rule allows only a synchronous `from` or `parse` that returns its own class, and it puts an asynchronous act on the object that owns the resource ([ADR 0020 of zukhruf's eslint package](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/eslint/docs/adr/0020-no-static-method-is-a-warning-until-the-packages-move-off-their-statics.md)). Here that object is the folder.
- **The class in `@zukhruf/fs` now.** The class knows nothing of Parquet, so `@zukhruf/fs` is its better home. But it has only two users, and the Rule of Three extracts at the third. Its error, `ParquetFolderUnavailableError`, is also of this package, so a move needs another error.

## Consequences

- A caller that picks files by its own rule has the same links, the same check and the same errors as `ParquetFolder`.
- The Hugging Face SDK depends on this package for the walk. If a third user comes, the class moves to `@zukhruf/fs`.
- Each listing asks the disk again. Only the questions of one listing about its folders share their answers. A question about a file goes to the disk each time.
- **A plain folder below the root is not checked.** When a program swaps it during a listing, its files can be left out with no error (#11036).
- **A `read` can keep its walk.** If it stores the walk in an outer variable, it can use the walk after the listing and get old answers about the folders. No type stops this.

## Confirmation

The class, its tests and the use in `ParquetFolder` are in commit `53b28e314`. The use in `WrittenFiles` is in commit `b8e399914`.

[src/linked-file-system.test.ts](../../src/linked-file-system.test.ts) uses the class directly:

- "each listing of one object sees the folder as it is then": two calls on one object, with a file deleted and another one written between them.
- "a file system refuses a root that is not absolute", and the same for "has a .. part".
- "a listing fails when another folder took the place of the root during it", and the same for "the folder that a link leads to".
- "a listing fails when an empty folder took the place of a root with no link during it". With the check of the root removed, this test failed.
- "a listed file that went away with the root is not reported as the only thing missing", and the same for "the folder that a link leads to".
- "a read that fails in a folder that stayed gives its own error".

[src/manifest.test.ts](../../src/manifest.test.ts) counts the questions of one listing to the disk:

- "each more file in a folder of a manifest is one more question to the disk": 20 files in one folder ask 19 questions more than one file.
- "two globs that go into one folder read it once": two globs ask as many questions as one. When `readDir` did not keep its answers, the count was 14 in place of 13, and this test failed.

The calls of `stat` and `lstat` were counted for one listing of 5,000 files in the folder `data/x/y`. In the first draft, a manifest made 70,011 calls, because each file asked for its folders again. Now it makes 5,024. The count of the manifest ran again for this ADR on Node.js 26.15.0, and gave 5,024.

"a folder that a program wrote has every file in it, also through links" in [dataset-folder.test.ts](../../../../hugging-face/dataset/src/dataset-folder.test.ts) lists `.huggingface.yaml` and the files behind two links, and leaves `.git` out.
