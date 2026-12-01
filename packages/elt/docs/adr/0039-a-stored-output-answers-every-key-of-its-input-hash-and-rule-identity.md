# A stored output answers every key of its input hash and rule identity

Status: Accepted 2026-12-02 (backlog #6866, commit C1).

Decision-makers: the session of zukhruf #5475 decided from the paper of #6866; Ezz delegated the design ("proper design with no backward compatibility. be ruthless", 2026-12-01).

A computed dataset keeps one output for each key, with the SHA-256 of its input and its rule identity (ADR 0005). Until now a refresh reused only the output stored under the same key. Two keys with one text made the rule run twice, and a text that moved to another key ran again. Both happen often. Passages are keyed `<source>:<seq>`. A passage that is added in the middle of a row moves every later passage to a new seq, so each later key gets the text of the key before it. Short texts such as a signature or a heading repeat under many keys. An embedding model is then paid for vectors the dataset already holds.

ADR 0005 already gives the rule: an output is a function of its input hash and its rule identity. Call this pair the address of the output. LlamaIndex's `IngestionCache` keys a transformation's output by the hash of its input and of the transformation in the same way, and a build cache keys an action by the hash of its inputs and its command.

## Decision

1. **A key takes a stored output of its address.** For each key that is due, the refresh looks for a stored row of any key with the same address whose status is `computed` or `empty`. It writes that row under its own key, with the values or the parts of the stored row, through `settle`, as if the rule had made it. The rule is not called. The row reads as `computed` (or `empty`) in the dataset and in its history.
2. **A failed row is never reused.** A failure says nothing about what the rule makes: a model can time out, and a file can be missing from its storage. A row of an input that the rule does not handle (rule identity `unsupported`) is not reused either: no rule made it.
3. **The rule makes each address once.** The refresh groups the due keys by address. It gives the rule one input of each group, and the result settles every key of the group in the same commit.
4. **The refresh reads every reused row before it changes one.** `prepare(keys, reuse)` gives `reuse` every stored row, also the row of a key with no input. `reuse` gives the keys of the rows to read. The destination reads those rows with their values or parts, then removes the rows whose key has no input, in the same transaction. So a key whose input is gone can still give its output to a new key, and a row that is itself due (a seq shift) is read before the refresh writes its new output. `PreparedOutputs` no longer gives `stored`; it gives `reused`.

The invariant holds for each rule of elt:

- `DocumentText`: the key is the ref, which names the file by the SHA-256 of its bytes, and the input is that ref. Two keys never share an input, so only an output stored under the same key is reused, as before.
- `Embedding` and `Chunking`: the input is the text, and the identity names the model and the dimensions, or the version, tokenizer and sizes of the cutter.
- `PassageChunks` and `OnePart` of `@eltjs/vectorizer`: with a most id length, their output (a failure when the passage ids are too long) depends on the source key. The key is then part of the input, so the address already holds it, and reuse across keys does not apply.

A rule whose output depends on something outside its input and its identity breaks ADR 0005 already. Such a rule must put that thing into its input or its identity.

## Considered Options

- **Reuse only the output of the same key, as before.** A seq shift then calls the model again for every later passage.
- **A cache table of outputs by address, beside the dataset.** It holds the same rows twice. It also needs its own removal, and a reader of the dataset would not see it.
- **Reuse a row by address in the destination, in SQL.** Each destination would keep its own copy of which rows are due and which may be reused, three times. A copy in SQL also needs a temporary row when two keys swap their texts.
- **Read the reused rows after `prepare` removed the rows with no input.** A text that moves from a key that is gone to a new key would be computed again.

## Consequences

- A refresh calls the rule once for each address that no stored computed or empty row holds. Each other due key is a write.
- A destination's `prepare` takes `reuse`, reads the rows of the keys it gives (the values of a rule, or the parts of a table rule, decoded from their stored form), and gives them as `reused`. `reusedRow` of elt builds each row from what the destination read.
- The pending count in `derived_status` counts every due key, also the keys that reuse settles.
