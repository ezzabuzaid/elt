# The repair command of a `--local-dir` folder has a placeholder, since nothing that `hf` writes there names the dataset

Status: Accepted 2026-12-25 (backlog #10078).

Decision-makers: the elt session of #10078, from the live run that found the defect and a read of every file that `hf` 2.7.0 writes there.

When a dataset is incomplete or unavailable, the error can give an `hf download` command that repairs it. That command needs the name of the dataset, `<owner>/<name>`. For a cached dataset the caller gives the name as `repository`, so the command is complete ([`cached-dataset.ts`](../../src/cached-dataset.ts)). For a downloaded folder, which `hf download --local-dir` filled, the caller gives only a path. An error of a folder that a program wrote has no command.

A download of `openai/openai_humaneval` with `hf` 2.7.0 wrote these files below `.cache/huggingface`:

| File                       | Content                                                     |
| -------------------------- | ----------------------------------------------------------- |
| `.gitignore`               | `*`                                                         |
| `CACHEDIR.TAG`             | a fixed signature and comment                               |
| `download/<path>.metadata` | the record of a file: its commit, its etag and a time       |
| `download/<path>.lock`     | nothing                                                     |
| `trees/<commit>.json`      | the listing: the path, the size and the hashes of each file |

None of them names the dataset. The card of a dataset, `README.md`, can name it, as the card of this dataset does. But the author of the dataset wrote that text, not `hf`, and nothing says which name in it is the right one.

## Decision

Each command in an error of a downloaded folder has the placeholder `OWNER/NAME`, and the error says what to put there: "In the command that you run, put the name of the dataset in place of OWNER/NAME".

- **A shell takes the placeholder as a plain word.** Thus a command that a reader pastes too early gets its answer from `hf`, not from the shell.
- **The way back has the placeholder `COMMIT`, for the same reason.** When the folder has a record, the error also says how to go back to another commit: "put it in place of COMMIT". Only the reader knows which commit that is.
- **The rest of the command is complete.** It has the path of the folder. It also has `--revision` with the commit, when a record or a listing gives one.

The texts are in [`dataset-origin.ts`](../../src/dataset-origin.ts) and [`local-downloads.ts`](../../src/local-downloads.ts).

## Considered Options

- **The placeholder `<owner>/<name>`.** A shell reads `<` and `>` as redirections. In the live run, bash answered `owner: No such file or directory` with exit code 1, and `hf` did not start.
- **The real name.** `hf` does not record it in the folder.

## Consequences

- The reader must know the name of the dataset and put it in the command.
- When the placeholder stays in, `hf` 2.7.0 stops with exit code 1 and the first line `Error: Dataset 'OWNER/NAME' not found.`
- That run adds, removes and rewrites no file. It changes only the modification time of one folder, `.cache/huggingface/download/openai_humaneval`, which holds the record of the missing file.
- Open: no run checked whether a running watch takes that time for a change. The values that `HuggingFaceDatasetVersion` reads (the commit, the missing files and the stamp of each file) were the same before and after.

## Confirmation

- **Tests**, in [`dataset-folder.test.ts`](../../src/dataset-folder.test.ts) (b8e399914): "the error of a --local-dir says what to fill in, and its commands have no redirection, when …" has 7 cases, one for each way to an error with a command. "the error for a newest record … has its commit and the way back" checks `COMMIT`.
- **Mutations**: 10 changes to the placeholders, the sentence and the classes that add it each failed a test. One of them put `<owner>/<name>` back, and it failed all 7 cases.
- **Live**, 2026-12-25, `hf` 2.7.0. One data file of the downloaded folder was deleted, and the commands ran in this order:

| Command                                     | Exit code | Result                                                            |
| ------------------------------------------- | --------- | ----------------------------------------------------------------- |
| as printed, with `OWNER/NAME`               | 1         | the file is still missing                                         |
| with `openai/openai_humaneval` in its place | 0         | no file is missing                                                |
| the way back, with `COMMIT` left in         | 1         | `Error: Revision not found in dataset 'openai/openai_humaneval'.` |
