# A computed refresh keeps a consumer position over the change log of its inputs

Status: Accepted 2026-12-10 (elt backlog #7810, step 4).

Decision-makers: Ezz decided on 2026-12-10 to move the position and its skip rule into elt core, at strike 3 of the Rule of Three. The implementer session of 2026-12-10 chose the port.

elt-postgresql ([ADR 0018](../../../destinations/postgresql/docs/adr/0018-a-computed-refresh-keeps-its-position-and-skips-while-no-input-changed.md)), elt-sqlite ([ADR 0013](../../../destinations/sqlite/docs/adr/0013-a-computed-refresh-keeps-its-position-and-skips-while-no-input-changed.md)) and elt-sqlserver ([ADR 0021](../../../destinations/sqlserver/docs/adr/0021-a-computed-refresh-keeps-its-position-and-skips-while-no-input-changed.md)) each kept a copy of one rule: a computed refresh that ended `current` keeps a position in a `@zukhruf/checkpoint` consumer group, and the next refresh ends `current` at once while no input changed since. Each copy had its own position format and its own skip condition. elt-sqlserver [ADR 0012](../../../destinations/sqlserver/docs/adr/0012-the-rules-that-the-destinations-share-move-into-elt-before-the-third-destination.md) puts the refresh rules that the destinations share in `@eltjs/elt`, beside `refreshComputed`, so that a destination writes only its storage.

## Decision

1. **The position is elt's.** It is `{ fingerprint, inputs, outputs }`: the rule's `fingerprint()`; for each input, in the order of `from`, its identity, the epoch of its numbering and the mark taken before the reads; and the identity of each table, history and view of the dataset, by name. One epoch and one mark for each input fits a destination whose inputs are in other files (elt-sqlite) and one whose inputs share one numbering (elt-postgresql, elt-sqlserver).
2. **elt claims and commits it.** The consumer group is the dataset's name, the stream is the SHA-256 of what the dataset declares of its tables, and the partition is `'0'`, as [ADR 0038](./0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md) keeps a copy's checkpoint. The refresh commits a new position only after a compare that read the inputs, ended `current`, and was not stopped. A commit that a later claim fenced (`CheckpointFencedError`) is ignored, as the later refresh keeps its own.
3. **elt owns the one skip rule.** A refresh ends `current` at once, with no counts, when every one of these holds: a position exists; the fingerprint is the same; each relation of the dataset has the same identity; each input has the same identity and epoch, and its mark is not before its `min_valid`; no input committed or replaced a row after its mark; and the refresh is a commit refresh, or the dataset has no failed row. Otherwise the refresh compares every input.
4. **Each destination gives only what its storage alone knows, through the `ChangeLog` port**: the checkpoint store; the identity, epoch and `min_valid` of each input as it is now; the identity of each relation of the dataset; the settled mark of each input, taken before the reads; whether an input changed after a mark (its `EXISTS` over `committed_in` and `replaced_in`, in as few round trips as its driver allows); and whether a failed row exists. The port is a structural type beside `PreparedOutputs`, and each destination has one small class that implements it.
5. **A position elt cannot read is reset.** A claim that throws `IncompatibleCheckpointError` (a format version this code does not know) or `CorruptCheckpointError` resets the dataset's stream, and the refresh compares every input and keeps a new position. A reset is the reader's next step for both ([checkpoint ADR 0012](https://github.com/JanuaryLabs/zukhruf/blob/main/packages/checkpoint/docs/adr/0012-the-package-owns-three-error-classes-one-for-each-next-step.md)), and a full compare rebuilds all that a position saves, so a format change needs no migration.
6. **A `View` keeps no log.** A destination whose `from` holds a view gives `log: null`, and each refresh compares every input and keeps no position.

Precedents: a Snowflake stream keeps an offset for its consumer and reads the changes after it; SQL Server change tracking reads `CHANGETABLE(CHANGES t, @last_sync_version)` and reinitializes when the version is before `CHANGE_TRACKING_MIN_VALID_VERSION`; a Kafka consumer group commits its offset after it processed the records, and a fenced member does not commit; Snowflake dynamic tables and dbt (`--full-refresh`) rebuild when the position is no longer valid.

## Considered Options

- **An abstract class that each destination's dataset extends.** `refreshComputed` already takes the destination's storage as structural callbacks (`inputs`, `prepare`), so the change log is one more of them.
- **A per-input question, such as `changed(input, mark)`.** elt-sqlserver runs one request at a time on a connection, and answered every input in one statement. One call for all marks lets each destination batch as its driver allows.
- **Keep each destination's format.** Three formats of one concept would keep three decoders and three skip conditions.

## Consequences

- The position has format version 2. A position that a destination stored before this change does not decode, and the claim fails with `IncompatibleCheckpointError`. A reset of the dataset's consumer group repairs it, and the next refresh compares every input.
- elt-sqlite takes the mark of an input before its read, in its own read transaction, not in the snapshot of the read. A commit between the two makes the next refresh compare, as in elt-postgresql and elt-sqlserver.
- elt-sqlserver asks for changes and for failed rows in two statements on a refresh after the passes, and in one on a commit refresh.
