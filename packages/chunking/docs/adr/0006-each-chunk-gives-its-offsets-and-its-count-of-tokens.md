# Each chunk gives its offsets and its count of tokens

Status: accepted by Ezz (2026-11-19). This decision changes `@eltjs/elt` and each destination too.

Superseded in part on 2026-12-02 (#6866) for `part_hash`. A chunk has no part hash since elt 90ea20af. The offsets stay place columns, and `tokens` stays a content column. A chunk that only moved keeps its text, so the embedding reuses the stored vector of that text by its input hash and rule identity ([ADR 0039 of elt](../../../elt/docs/adr/0039-a-stored-output-answers-every-key-of-its-input-hash-and-rule-identity.md)), not by a part hash.

A reader that cites a chunk, or highlights it in its document, must know where the chunk is in the text. A host that checks its sizes must know how many tokens each chunk counts. `RuleColumn` of elt has two types, `text` and `blob` (`packages/elt/src/core/rule.ts`), so a rule cannot give a number.

The leaders give the offsets of each chunk:

| Leader                      | Offsets                                                            | In the key of the chunk                                                               |
| --------------------------- | ------------------------------------------------------------------ | ------------------------------------------------------------------------------------- |
| LlamaIndex `TextNode`       | `start_char_idx`, `end_char_idx`, fields of their own              | no: `hash` is the SHA-256 of the text and the metadata (`schema.py`)                  |
| LangChain `add_start_index` | `start_index` in the metadata (`langchain_text_splitters/base.py`) | yes: `index()` hashes the content and the metadata (`langchain_core/indexing/api.py`) |
| Haystack `DocumentSplitter` | `split_idx_start` in the meta                                      | yes: `Document.id` hashes the content and the meta (`dataclasses/document.py`)        |

Each of the three counts offsets in Python string indexes, that is, in code points.

## Decision

- `RuleColumn` gets an `integer` kind: `{ type: 'integer'; description: string }`. Its value is a `number` that is a safe integer. SQLite keeps it as `INTEGER`, Postgres and SQL Server as `BIGINT`, as each destination keeps an `integer` column of a stream. A value that is not a safe integer fails its input with an error that names the column.
- `Chunking` gives two content columns, `text` and `tokens`, and two place columns, `start` and `end` (ADR 0026 of elt). `tokens` is `tokenizer.count(text)`. `start` and `end` are offsets in code points in the text that `read()` gives, the columns of `fields` joined with line breaks; `end` is exclusive. The text of the chunk is the slice from `start` to `end`.
- The offsets are place columns, as LlamaIndex keeps them out of the hash of a node. An edit before a chunk moves its offsets and keeps its part hash, so the chunk keeps its vector. `tokens` comes from the text only, so it is a content column.

## Considered Options

- **Integer rule columns later.** A reader cannot cite or highlight a chunk until then.
- **`tokens` only.** The same: no offsets for a reader.
- **Offsets in the part hash, as LangChain's `index()` and Haystack.** An edit near the start of a document gives each later chunk a new part hash, and the model embeds each of them again.
- **Offsets in UTF-16 code units, as a JavaScript string counts.** `substr` of SQLite and `substring` of Postgres count code points, and so does each leader.
- **Offsets in code points as place columns, and `tokens` as a content column.** This option was selected.

## Consequences

- A reader in SQL finds the text of a chunk in its document with `substr(content, start + 1, end - start)` in SQLite and `substring(content from start + 1 for end - start)` in Postgres. SQL Server counts code points in `SUBSTRING` only with a UTF-8 or supplementary-character (`_SC`) collation; with another collation, a character outside the Basic Multilingual Plane counts as two.
- A reader in JavaScript converts with `[...text].slice(start, end).join('')`.
- Since [ADR 0007](./0007-the-chunks-of-a-text-tile-it.md), the offsets of the chunks of a text tile it: the first `start` is 0, the last `end` is the length of the text in code points, and no chunk starts after the end of the chunk before it.
- A chunk that only moved is written again in the parts table with its new offsets. Its row in the dataset of vectors does not change.

Sources: #4737.
