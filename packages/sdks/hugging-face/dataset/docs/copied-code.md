# Code copied between packages

Code that another package also has, as the Rule of Three asks. Make each fix in every place that its section lists, and name those files in the commits.

## The layout of the hub cache

`hf download` puts a repository in the folder `<type>s--<owner>--<name>` of the cache. `refs/<ref>` there has the commit of a branch or a tag, and `snapshots/<commit>/` has the files of a commit.

It is in two places:

- `src/cached-dataset.ts` in this package
- `src/hugging-face-cache.ts` in `packages/model-discovery` of [zukhruf](https://github.com/JanuaryLabs/zukhruf), which is the first one

A third place extracts it. The first candidate is `@huggingface/hub` of the vendor. Its 2.19.0 exports `getRepoFolderName`, but it does not read `trees/`. This package does not depend on it for that one line: it is 3.4 MB, and it brings `@huggingface/tasks` (2.9 MB) and `@huggingface/xetchunk-wasm`.

What differs here:

- One dataset at one revision. There, every model, at each of its revisions.
- The files are those of `trees/<commit>.json`, so a file that is not downloaded yet is known. There, they are those of the snapshot folder.
- A ref that is not there is an error. There, a repository with no `refs/` is read.

## A listing that goes through links

A folder is listed with each link as what it leads to. A link back to a folder that led to it is passed over, so a loop ends. A link that leads to nothing is an error, since to leave it out would say that the files behind it are deleted.

It is in two places:

- `src/written-files.ts` in this package
- `src/linked-file-system.ts` in `packages/sdks/parquet/files`, which is the first one

What differs here:

- It lists every file, since the card can name any of them. There, a glob says which folders to go into.
- It gives no identity of a folder, and does not refuse a name that is not UTF-8. The caller reads the data files through sdk-parquet-files, which checks both for the files that it is given.

## The name of a shard

`<name>-NNNNN-of-NNNNN<rest>` is one file of a set, and the second number is how many there are.

It is in two places:

- `src/shard-sets.ts` in this package
- `src/data-files-search.ts` in `packages/hugging-face` of zukhruf, which is the first one

What differs here: the numbers are read, to find one that no file has. There, only the text before them is, since it is the name of a split.

## A root is an absolute path with no `..`

`src/absolute-path.ts` in this package and the constructor of `src/parquet-folder.ts` in `packages/sdks/parquet/files` refuse the same roots with a `TypeError`.
