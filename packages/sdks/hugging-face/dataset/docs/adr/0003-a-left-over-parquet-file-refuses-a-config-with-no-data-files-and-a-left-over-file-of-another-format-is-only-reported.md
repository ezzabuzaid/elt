# A left-over Parquet file refuses a config with no `data_files`, and a left-over file of another format is only reported

Superseded in part on 2026-12-25 (#11039) for two points.

- **A `data_dir` that is a glob has the reach of a plain folder.** Beside a config with `data_dir: ".e*"`, a config with no `data_dir` is not refused for `.en/other.parquet`. With `data_dir: "e*"`, `en/.h/a.parquet` and `en/test.PARQUET` refuse the config. The rules of `@zukhruf/hugging-face` say which folders the glob matches, so `*` does not match `.old`. The code is in [`search-area.ts`](../../src/search-area.ts).
- **In a dataset with no configs in its card, a data file of another format that has a split is only reported too, when `datasets` leaves it out.** `a.parquet` beside `stats.json` loads, and `stats.json` is in `undeclared`. `datasets` 5.2.0 reads each split by its most common suffix, and `.parquet` wins a draw. When another suffix wins a split, or a split has no Parquet file, the config is refused with the new problem `mixed-formats`. From a config of a card, `datasets` leaves no file out: with `stats.json` beside `a.parquet` it failed. So that config is still refused as `not-parquet`. The code is in [`inferred-format.ts`](../../src/inferred-format.ts).

The tests of both points are in [dataset-revision.test.ts](../../src/dataset-revision.test.ts). On 4,000 random folders with no card, `datasets` 5.2.0 and this SDK were compared on 2026-12-25. The second point changed the answer of 93 of them from a refusal to a load, and each one gave the files that `datasets` gives, in the same splits.

Status: Accepted 2026-12-25 (backlog #10078).

Decision-makers: Ezz, for the refusal: Ezz took the recommended option of the paper of #10078, "The patterns of `datasets`, and a refusal when they leave a Parquet file out", with the answer "Go, as on paper (Recommended)" to the question "Do I build the Hugging Face source as it is on paper, with its four recommended choices?". The elt session of #10078, while Ezz was away, for the reach of the refusal (the letter case, the hidden files, the `__` folders, and only a report for another format), from the review and its probes.

A config can have no `data_files`. This is the one config `default` of a dataset with no card, or with a card that has no `configs`. It is also each config of a card that has no `data_files`, with or without a `data_dir`. `datasets` then searches for the files by their names, and the first rule that matches wins. The rules are in the [README of `@zukhruf/hugging-face`](https://github.com/JanuaryLabs/zukhruf/tree/main/packages/hugging-face#read-a-dataset-with-no-card).

A file is **left over** when this search gives it no split. Some of these files match no pattern of the rule that wins. Others are **passed over** because of their names: neither a search from the root looks at them, nor one from a `data_dir` that a config with no `data_files` has as a plain folder. Such a file is hidden, is in a hidden folder or in a `__` folder, or has a suffix in capitals.

`datasets` 5.2.0 can leave Parquet files over with no message. Beside `train.parquet`, it did so for each of `other.parquet`, `other.PARQUET`, `.hidden/test.parquet` and `__old/test.parquet`: it loaded only `train.parquet`. It does not do so each time: with `test.PARQUET`, which has a split of its own by its name, it failed.

`datasets` reads and forgets. The Hugging Face source of elt remembers: it deletes the rows of a file that the dataset does not have any more. In the review before the commit, `test.parquet` became `test.PARQUET`, and the next run deleted its two rows with no error.

## Decision

A left-over Parquet file refuses its config, and a left-over data file of another format is only in `DatasetRevision.undeclared`.

- **The refusal is of the config.** `read()` gives the config with `kind: 'refused'` and the problem `unplaced-files`, which names only Parquet files. `select()` throws `RefusedDatasetError` when the selection has that config. A selection of the other configs does not throw for it.
- **A Parquet file is known by the end of its name.** `.parquet`, `.geoparquet` and `.gpq` count in any letter case. `.parq` is no Parquet suffix here, and `test.parq` is reported nowhere.
- **A Parquet file that `datasets` passes over counts too.**
- **Only the files that the config is about count.** With a `data_dir`, these are the files below it. With none, they are all the files of the dataset. The next point has an exception. A left-over file of one `data_dir` does not refuse the config of another.
- **A file that only the search of another config looks at does not count, when the `data_dir` of that config is a plain folder.** One config has no `data_dir`, and another has `data_dir: .old`. Neither has `data_files`. The search of the second config looks at `.old/other.parquet`, so the file is not passed over. When that search gives it no split, the file refuses only the second config. The same is true for `__old`. It is not true for a `data_dir` that is a glob: beside a config with `data_dir: ".e*"`, a config with no `data_dir` is refused for `.en/other.parquet` when no resolved config has that file.
- **A `data_dir` that is a glob has a smaller reach.** With `data_dir: "e*"`, `en/other.parquet` refuses the config. A file that `datasets` passes over, such as `en/.h/a.parquet` or `en/test.PARQUET`, is only in `undeclared`.
- **Another resolved config can have the file.** A file that `datasets` passes over then refuses no config. A file that it does not pass over still refuses a config whose own search looks at it and gives it no split. In both cases the file is not in `undeclared`, since its rows are in a config.
- **A left-over Parquet file that no resolved config has is in `undeclared` too.** Thus a caller that selects only the other configs can still see it.
- **Another format is a data file that `@zukhruf/hugging-face` knows,** such as `requirements.txt` or `other.csv`. When `datasets` passes over such a file, as over `.h/a.csv` or `x.CSV`, the file is reported nowhere. No row of Parquet is lost with it.

A config with `data_files` is not refused for a file that it does not name, because the author wrote which files it has. A data file that no config of the card names is only in `undeclared`.

### The difference from `@zukhruf/hugging-face`

[ADR 0005 of `@zukhruf/hugging-face`](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/hugging-face/docs/adr/0005-the-search-of-a-config-with-no-data-files-refuses-what-it-would-leave-out.md) also refuses with `unplaced-files`. This SDK uses its search and changes the reach in two ways:

| Left-over file                                 | `@zukhruf/hugging-face` | This SDK               |
| ---------------------------------------------- | ----------------------- | ---------------------- |
| Parquet, not passed over                       | refuses the config      | refuses the config     |
| Parquet, passed over                           | does not name the file  | refuses the config     |
| A data file of another format, not passed over | refuses the config      | only reports the file  |
| A data file of another format, passed over     | does not name the file  | does not name the file |

That package is for callers of each format, so a left-over CSV file can be a part of the table. This SDK reads only Parquet, so the rule is here, in [`placed-files.ts`](../../src/placed-files.ts).

## Considered Options

- **Exactly as `datasets`, silent drops too.** Rows can be absent, or deleted, with no message.
- **Refuse each dataset with no card.** This needs less code, since the search goes away. But a dataset with no card whose names give every file a split could not be read.
- **Only report a left-over Parquet file in `undeclared`.** This is right for a card with `data_files`, where the author decided. In a search by names, a guess left the file over, and nobody decided it.
- **Keep the reach of `@zukhruf/hugging-face`.** The first draft did. `requirements.txt` beside `train.parquet` and `test.parquet` refused the dataset, and `test.PARQUET` was reported nowhere.

## Consequences

- Some datasets that `datasets` loads in part are refused here. The author can give the config its `data_files`, or a caller can select the other configs. A caller that cannot change the dataset can read the files with globs of its own, through [`ParquetFolder`](../../../../parquet/files/README.md).
- How many public datasets have a left-over Parquet file was not measured.
- **The same stray file can refuse one dataset and not another (#11039, open).** With no card, and only `a.parquet` and `stats.json`, no name has a split. The last rule then puts every data file in `train`, so nothing is left over. The config has a file that is not Parquet, and it is refused as `not-parquet`. `datasets` 5.2.0 loaded `a.parquet` alone and did not name `stats.json`.
- When a config has more than one problem, `select()` gives the first one. With `run.eval` beside `a.parquet`, that is `unsupported-files`, and `unplaced-files` is the second in `configs`.

## Confirmation

The rule and its tests are in commit `b8e399914`. The tests are in [dataset-revision.test.ts](../../src/dataset-revision.test.ts):

- "test.PARQUET beside train.parquet refuses a dataset with no card", and the same for `test.GeoParquet`, `test.Gpq`, `.hidden/test.parquet`, `.test.parquet` and `__old/test.parquet`. Each file is also in `undeclared`.
- "test.PARQUET that no config of a card names is undeclared", and the same for the other five: a config with `data_files` is not refused.
- "a hidden Parquet file that a card names is in its config, and refuses no other one".
- "a folder whose only Parquet file is in capitals is refused with its name": the problem is `unplaced-files`, not `no-data-files`.
- "a config with a data_dir and no data_files is refused for the Parquet files that are below it": the selection of the config `en` works while `fr` is refused.
- "a hidden data_dir is refused only for the file that its search leaves out".
- "a text file beside two splits of Parquet is undeclared and refuses nothing".
- "a dataset with no card is refused for the Parquet file and not for the text file that its names leave out".
- "a text file that a config names stays in it when the search of another leaves it out".

Sixteen mutations of `parquet-path.ts` and `placed-files.ts` ran against the suite of the package on 2026-12-25, and the tests caught all of them. The rule also ran on 40,000 random folders and six cards. In each dataset with no refused config, every Parquet file was in a config or in `undeclared`.

The run of the review was repeated with the rule, through the source into SQLite. The run with `test.PARQUET` failed, and both rows stayed.

No test covers these cases: the `data_dir` that is a glob, `test.parq`, `.h/a.csv` and `x.CSV`, `run.eval` beside `a.parquet`, `a.parquet` beside `stats.json`, `.old/other.parquet` with a config that has no `data_dir` beside one with `data_dir: .old` (and the same with `__old`, and with `data_dir: ".e*"` and `.en/other.parquet`), and the file that is not passed over and that another config has. They ran for this ADR on 2026-12-25, with the built package on written folders. The last one printed this error, with the folder written here as `ROOT`:

```
The dataset in the folder "ROOT" is refused: its config "b" has no data_files, and a search by the names that `datasets` knows gives no split to "other.parquet". Leave the config out, or correct the dataset
```

`load_dataset` of `datasets` 5.2.0 ran on the same day, on folders with real Parquet files, for each answer of `datasets` to a named file in this ADR.
