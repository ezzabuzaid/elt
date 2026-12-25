# A class label column keeps its numbers, and its names go into the description

Status: Accepted 2026-12-25 (backlog #10078).

Decision-makers: Ezz, for the numbers with the names in the description: Ezz took the recommended option of the paper of #10078, "The number, and the names in the description of the column", with the answer "Go, as on paper (Recommended)" to the question "Do I build the Hugging Face source as it is on paper, with its four recommended choices?". The elt session of #10078, while Ezz was away, for two later points: a class label inside a list or a struct gets its names too, and a file that has the column but gives no names counts as one that does not agree.

A **class label** is a column whose values are numbers from 0, where each number is the place of a name. The Parquet file holds only the numbers, such as `0` and `1`. When `datasets` writes the file, it puts the names, such as `neg` and `pos`, in the footer, under the key `huggingface`. A person or an agent that reads the table with SQL sees `0` and `1`, and needs the names to know what they mean.

The names can be in two places: in the footer of each file, and in the `features` of the card. Each file has its own footer, so two files of one config can give different names for one column.

## Decision

The field keeps the number that the file has, and the **label names** go into the description of the field as a [column comment](../../../../parquet/files/CONTEXT.md#the-stream). This is the same for a cached dataset, a downloaded folder and a written folder.

- **The type comes only from the file.** The key `huggingface` only describes. The SDK decodes it ([Read what `datasets` says of the columns](../../../../../sdks/hugging-face/dataset/README.md#read-what-datasets-says-of-the-columns)), and the source writes the sentences ([feature-comment.ts](../../src/feature-comment.ts)).
- **The comment comes after the type.** The field `label` has the description `The column label of the files: an integer. 0 is neg, 1 is pos.`
- **A class label inside a list or a struct gets its names too,** with the part of the value that they are about: `In each item, 0 is O, 1 is B-PER.` or `In the field "verdict", 0 is O, 1 is B-PER.`
- **Files that do not agree give no names.** The comment is then `Its files do not agree on what its values mean.` ([config-table.ts](../../src/config-table.ts)). Each file of the config that has the column counts, also one whose footer says nothing of it. A file that does not have the column does not count.
- **The `features` of the card are not read.** The card is a second statement about columns that the files already describe, and it can differ from them. If the source took its types from there, a card that says `string` for a column of integers would change the values. `@zukhruf/hugging-face`, which reads the card, [gives no column types](https://github.com/JanuaryLabs/zukhruf/tree/main/packages/hugging-face#readme) for a related reason: the schema is in the Parquet files.
- **A key that nobody can read stops no load.** The field then has only the text of its type.

## Considered Options

- **The number, and a second field `label_name` with the text.** The stream then has a field that is not in the files, and one more name that can clash with a column.
- **The number only.** The names are lost for a reader of the table.
- **No names for a class label inside a list or a struct.** The first draft did this. The names of such a column were then lost, which is the option that Ezz did not take.
- **Skip a file that gives no names.** A later draft did this. In the review before the commit, one file gave `neg` and `pos`, and another held `5` with only the type `int32`. The description said `0 is neg, 1 is pos.` for both.

## Consequences

- SQL has to write the names itself, such as `CASE label WHEN 0 THEN 'neg' WHEN 1 THEN 'pos' END`.
- **When only the card has the names, a reader does not see them.** The description has only the type.
- **One file with no names takes the names away for the whole config.** The numbers still load.
- **The names are no rule for the values.** A number that has no name, such as `-1`, loads as it is.
- **Many names make a long description, and SQL Server refuses it over 7,500 bytes (#11025, open).** The source does not cut the names. The check is in [sql-server-descriptions.ts](../../../../../destinations/sqlserver/src/sql-server-descriptions.ts).

## Confirmation

The rule and its tests are in commit `b8e399914`. The tests are in [hugging-face-dataset-source.test.ts](../../src/hugging-face-dataset-source.test.ts):

- "what the features of the files say beyond the type is in the description of the column".
- "the description of a list says what its parts are", and the same for a list of large lists, a struct, a list in a struct in a struct, and a list of structs with two class labels.
- "label names that two files do not agree on are not in the description, which says so".
- "the description of a column with label names in one file is true of another file whose feature says only the type", and the same for a file "whose footer has no feature" and one "that does not have the column".
- "a file whose huggingface key is no JSON loads", and the same for a key that "has no value" and one that "has another form".

Twelve mutations of `columnComments` and `feature-comment.ts` ran against the tests of the source on 2026-12-25, and the tests caught all of them. Among them are "the first comment wins", "a column with no feature does not count", "a file without the column counts too", "no walk into a list" and "labels counted from 1".

No test covers a card that has `features`, or a number with no name. A program ran these cases for this ADR on 2026-12-25, with the built packages, written folders and SQLite:

| The files and the card                                            | The values in SQLite | The description after `The column label of the files: an integer.` |
| ----------------------------------------------------------------- | -------------------- | ------------------------------------------------------------------ |
| Names in the footer                                               | `0`, `1`             | `0 is neg, 1 is pos.`                                              |
| Names in the footer, and the value `-1`                           | `-1`, `0`            | `0 is neg, 1 is pos.`                                              |
| No key in the footer, and the names in the `features` of the card | `0`, `1`             | nothing                                                            |
| No key in the footer, and `string` in the `features` of the card  | `0`, `1`             | nothing                                                            |

With the names `label0` to `label999`, the description has 16,822 characters, and SQLite took the load. The check of `@eltjs/elt-sqlserver` ran alone on a description of the same text, with no server and no load:

```
The description of label takes 33644 bytes; a SQL Server extended property holds at most 7500
```
