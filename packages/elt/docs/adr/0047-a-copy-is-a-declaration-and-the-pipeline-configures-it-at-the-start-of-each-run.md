# A copy is a declaration, and the pipeline configures it at the start of each run

Status: Accepted 2026-12-18 (backlog #9332, #9318).

Decision-makers: Ezz approved the split of a copy's declaration from its binding in four steps (#9318, decision #4861, 2026-12-18), and rejected a lazy `Connection.deferred` factory, because it hides the declaration until a run. On the split that the evidence did not decide, a third type that holds a copy and its configuration, Ezz chose "No BoundCopy" (2026-12-18). The elt session "elt #9318 staged copy binding" chose from the evidence below where the configuration is made and which reader takes which type.

Before this decision, `new Copy(from, to, modes)` made its `CopyConfiguration` in its constructor (`packages/elt/src/core/copy.ts:68` at `5fa35d3c`). The configuration reads the stream's `primaryKey`, `sourceDefinedCursor` and `defaultCursorField` (`copy-configuration.ts`). So a host could declare a copy only after it held a stream that its source had described. A SQL Server source describes its tables only after it connects (`SqlServerSource.discover()`). Thus semantic-layer builds its SQL Server connections in an async function after it connects, and elt's `apps/web` exports `async function pipeline()` for the same reason (#9318). A copy held two things: what the host declares (a stream, a target, the modes), and what the stream's schema decides (the key, the cursor and the dedup policy that the copy leaves out).

Airbyte keeps the two apart. A connection keeps the selection of each stream. For each sync, the platform makes the configured catalog, and the source and the destination read it. A configured stream is the described stream with the sync mode, the cursor field, the destination sync mode and the primary key (`airbytehq/airbyte-protocol@79375c2c`, `protocol-models/src/main/resources/airbyte_protocol/v0/airbyte_protocol.yaml:528-569`). elt already had that type: `CopyConfiguration`, and `Source.read` takes a list of them as its catalog (`packages/elt/src/core/source.ts`, `read(catalog: readonly CopyConfiguration[], …)`).

## Decision

A `Copy` keeps only what its host declares: `from`, `to`, `modes` (`CopyModes`) and `id`. `Connection.configure()` makes a `CopyConfiguration` for each copy from its stream, its modes and the file reads of its target. It then runs the checks that need the stream: `Source.validate`, `Destination.validate`, an `id` for an incremental copy, and one copy for each stream. It gives each copy with its configuration, a `ConfiguredCopy` (`{ connection, copy, configuration }`).

- The pipeline configures every connection at the start of each run and each watch, before any read, in `#declare`. A connection that cannot configure is recorded as a failed attempt, as a failed validation was before.
- `pipeline.reset()` and `pipeline.clear()` configure every connection, and then reset or clear the copies that they name. A copy that is not of the pipeline, or that does not configure, stops them before they change anything.
- The read, the load, the checkpoint stream, a reset and a clear take the configured copy (`configured-copy.ts`, `replication.ts`).
- `DerivedDataset.validate` and `refresh`, and `CompositeDataset.validate`, take the configured copies of the run in place of the connections. The vectorizer checks its columns against the configured stream (`packages/vectorizer/src/declared-columns.ts`).
- An outcome, a `CopyProgress` and a sync history keep the declared `Copy`. They read only the copy's `id`, its stream's name, its target and its modes.

## Considered Options

- **A `BoundCopy` class that holds the copy and its configuration, and that every reader takes** (the first form of the #9318 redesign). Rejected by Ezz. It repeats `from`, `to` and `id` of `Copy` and the configuration of `CopyConfiguration`. Of its readers, outcomes, progress messages and sync histories read only what the host declares, and 122 assertions of the tests compare an outcome with the declared copy.
- **A lazy `Connection.deferred` factory that builds the copies at run time.** Rejected by Ezz (#9318): it hides the declaration until a run.
- **The configuration in the constructor of `Copy`, as before.** It needs the described stream before the declaration, which is the problem.

## Consequences

- A declaration that only the stream can refuse is refused at the start of a run, not at `new Copy`. An example is `primaryKey` for a stream with a key (`Stream <name> defines its own primary key; omit primaryKey`). The sync history records it as a failed attempt of the connection.
- Nothing reads a configuration before a run starts. Thus #9333 can make a copy name its stream and let the pipeline find the stream in the source's catalog at the start of each run.
- A kind of derived dataset reads `copies` in place of `connections`. context-compiler's `Reports` moves in context-compiler #9367.

## Confirmation

- `packages/destinations/sqlite/src/sqlite-passes.test.ts`, "a copy that selects a key for a stream with its own key is declared, and the run refuses it before it reads and records why": `new Copy` builds, and the run rejects and records the failed attempt. A mutant of the built `Copy` whose constructor makes its configuration again, as before this decision, fails the test (write-test's `mutate.mjs`: CAUGHT, `TypeError: Stream notes defines its own primary key` at `new Copy`).
- `packages/destinations/sqlite/src/index.test.ts`, "partition declarations are validated before extraction": `Connection.configure()` refuses a key that narrows the stream's own key.
- The type checker refuses every read of `copy.configuration`: `Copy` has no such member.
- The lint, typecheck, test and build targets of every project that depends on elt are green on Linux, and the projects tagged `platform:darwin` are checked by CI on macOS.
