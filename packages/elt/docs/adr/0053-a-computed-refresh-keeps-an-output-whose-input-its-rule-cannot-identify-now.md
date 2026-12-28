# A computed refresh keeps an output whose input its rule cannot identify now

Status: Accepted 2026-12-22 (backlog #9688).

Updated 2026-12-28 (backlog #11930): the refresh now knows this for each row. An output stays only when the position holds the `fingerprint()` of now, and the `committed_in` of the row is not after the mark of the outputs in the position ([ADR 0046](./0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md)). So after a failed refresh of the same rule, each output that it did not write stays. A row that another rule wrote does not stay, so the fourth consequence below is no longer true when the host goes back to the old rule. An output that the failed refresh itself wrote is computed again, as nothing records which rule a failed refresh had. A position of version 2 or 3 has no mark, so there the `fingerprint()` alone decides, and the row can be one that a failed update wrote. A store that was restored from a backup has another epoch than the position, so there the mark proves nothing either, and a row that is not after it stays in the same way. Such a row stays, but the refresh keeps no new position over it. Each refresh then compares every input until the rule can identify the input again, and that refresh makes the row again if another rule wrote it. The cost is accepted: a new position would keep a wrong row for good, with the status `current`. An input that the rule never identifies does not cause this, because its row already has the `identity` of its `UnidentifiedInput`.

Decision-makers: Ezz chose it on 2026-12-22: "Texts survive an unplugged disk. A new parser with a missing file still shows an error." The elt session of #7169 proposed it from a measurement.

A computed dataset makes an output again when its rule identity changes ([ADR 0005](./0005-an-output-is-made-again-when-its-rule-identity-changes.md)). Some parsers, such as `MacOSDocumentParser`, read the first bytes of a file to identify it. When the storage did not hold the file, `DocumentText` gave the identity of the parser itself. That is not the identity that the row has, so the refresh computed the output again, failed, and wrote the error over a text that was still right.

Measured with a `DirectorySource` and its originals into SQLite: 3 files on an unplugged disk and an edit of a file elsewhere gave 3 lost texts, and 3 parses when the disk came back.

## Decision

A rule that cannot identify an input now says so, and the refresh keeps the output that is still right.

1. `identity(input)` of a `Rule` and a `TableRule` gives a string, `null`, or an `UnidentifiedInput`. An `UnidentifiedInput` holds the `identity` that names the row when no output can stay.
2. The refresh keeps the stored output, and does not compute, when all of these are true: the input hash is the same, the status is `computed` or `empty`, and the rule did not change since the last refresh that ended `current`. In every other case the refresh goes on with the identity that the answer holds, so a missing file fails its row with the message of its storage.
3. The rule did not change when the position of the dataset ([ADR 0046](./0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md)) holds the `fingerprint()` of now. No position, or no change log, counts as a changed rule.
4. `DocumentText` gives an `UnidentifiedInput` for a `StoredFileMissingError`. Each other error of the storage still fails the refresh.

## Considered Options

- **Keep the text also under a new parser.** Ezz refused it: the text is then not what the parser of now makes, and the reader must see that.
- **Throw an error that the refresh catches.** The refresh would have to know the errors of a file storage. A rule can read something other than files.
- **Give a string with a special meaning.** Any string is a valid rule identity, so the type could not tell the two apart.

## Consequences

- A text stays while its file is out of reach, and nothing is parsed when the file is back.
- A reader does not see in the dataset that the file of a kept text is out of reach.
- A computed dataset that reads a `View` has no change log, so it keeps no such output.
- The position tells of the last refresh that ended `current`, not of each row. When a refresh with a new rule stops before its end and the host goes back to the old rule, a row that the new rule made stays while its input cannot be identified. In the other direction, when the refresh with the new rule starts again, a row that it already made is computed again and fails.

## Confirmation

- `packages/destinations/sqlite/src/computed-dataset.test.ts`, through a `Pipeline`: a text stays and only the other input is parsed, also once the file is back; an empty output stays empty; a new parser fails the row, over a table and over a view; a file that was never stored and a row that failed before fail with the message of the storage; a changed input is computed.
- Ten changes that each break one part of the decision, such as no check of the rule, of the status or of the input hash, each fail at least one of these tests.
