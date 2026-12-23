# A copy names its stream, and the pipeline discovers each source at the start of each run, within a limit

Superseded in part on 2026-12-18 (#9392) for what a failed discovery and a missing stream stop. A discovery that fails, or takes longer than its limit, fails only its connection, as a read does: each of its copies gets the failure with its failure type, `run()` tries a transient one again with a new discovery on the back-off of its retries and rejects with a `PipelineError`, and a watch yields the failed pass, stops the connection on a config failure and discovers again on a system or a transient one while the other connections watch. A copy whose stream the source does not have fails alone, as config, and the other copies of the connection read. The derived datasets are checked once every connection is configured. Ezz chose this on 2026-12-18 ("Per connection, like a read"), after the SQL Server source's tests of a refused login, a killed session, a revoked grant and an unreachable server showed that a failure of discovery stopped every connection, against ADR 0020 and ADR 0043. Tests: `sqlite-passes.test.ts`, "a source that cannot describe its streams fails only its own connection…" and the three discovery tests; write-test's `mutate.mjs` breaks the built code four ways, and each break fails a test.

Superseded in part on 2026-12-19 for a copy whose stream does not support its sync mode. Since the pipeline discovers each source again each run, a stream's declarations can change as its upstream changes: a SQLite table whose key starts to hold a NULL, or a SQL Server table that loses its primary key, no longer supports incremental. Such a copy now fails alone, as config, with `Stream <name> does not support <mode>`, as a missing stream does, and the other copies and connections read; before, it was a refused declaration that stopped every connection. Ezz chose this on 2026-12-19 ("Fail that copy alone") after the general SQLite source's test of a NULL in a key stopped the whole run. `Connection.configure` gives `{ configured, unconfigured }`, each unconfigured copy with its error. Test: `sqlite-passes.test.ts`, "a copy whose stream does not support its sync mode…".

Superseded in part on 2026-12-23 (#9249, #9696, #9697): "The derived datasets are checked once every connection is configured", in the note of 2026-12-18, no longer holds. The pipeline checks them at the start of each run and each watch against every copy that it declares (`ConnectionCopy`), and gives the same copies to each refresh, so a copy that the run could not configure no longer hides its table from the datasets that read it. Before, a failed discovery made a computed dataset delete its outputs, and a missing stream refused the whole run when a dataset read its table. Only a check that needs the schema of a stream, such as the columns that a vectorizer reads, skips a copy that is not configured. Test: `missing-inputs.test.ts` of elt-sqlite.

Status: Accepted 2026-12-18 (backlog #9333, #9335, #9318).

Decision-makers: Ezz approved the split of a copy's declaration from its binding (#9318, decision #4861). On the splits that the evidence did not decide, Ezz chose on 2026-12-18 that a copy names its stream with the type `{ readonly name: string }`, which a `Stream` satisfies ("{ name } type"), that the method is `discover({ signal })` and not `catalog({ signal })`, and that #9335, the record of a copy whose stream is missing, ships in this step ("Merge #9335 into #9333"). The elt session "elt #9318 staged copy binding" chose the limit and the failure types from the evidence below.

[ADR 0047](./0047-a-copy-is-a-declaration-and-the-pipeline-configures-it-at-the-start-of-each-run.md) made the pipeline configure each copy at the start of each run, but a copy still held a `Stream` object, so a host still needed its source's described streams before it could declare a copy. A SQL Server source describes its tables only after it connects. The rule at `packages/elt/src/core/source.ts` said: "Selections must use these exact Stream objects: a stream's schema shapes the destination, so a matching name is not enough."

The leading tools name a selected stream by a string and discover at each sync (research report `elt-9333-discovery-limits`, 2026-12-18):

- Airbyte keys a stream by `StreamDescriptor { name, namespace }`, and bounds the discovery inside a sync with a constant of its platform, 30 minutes, that no connection sets. When it expires, the sync goes on with the catalog that the connection stored.
- Meltano matches `select` patterns against `tap_stream_id`, and dlt takes `table_names: string[]`. Neither bounds a discovery: Meltano fails the run when discovery fails, and dlt fails when a named table is missing.
- semantic-layer, the host that discovered SQL Server before the pipeline did, stopped a discovery after 10 minutes and tried again (`apps/server/src/warehouse/writer.ts`, `CONNECT_WITHIN_MS`).

## Decision

A `Copy` names its stream: `from` is `Pick<Stream, 'name'>`, and the copy keeps only `{ name }`. `Source.discover({ signal })` gives the streams of a source as it describes them now; a source whose streams are fixed gives its catalog. At the start of each run, each watch, and each `reset` or `clear`, the pipeline asks each source to discover, and `Connection.configure(catalog)` configures each copy with the stream of its name.

- **The rule of exact streams holds for a configuration, not for a copy.** Its reason stays: the stream that shapes the destination is the source's own object. The binding gives that object before any destination is shaped, so a copy needs only the name. `Source.validate` still refuses a configuration that holds a stream that is not of the source's catalog.
- **The limit.** The pipeline gives each discovery 10 minutes on its own clock (`discoveryLimitMs` in `pipeline.ts`), and aborts the discovery's signal when they pass. The sources discover side by side. A discovery that the limit stops fails with a `TimeoutError` of the failure type `transient`; any other failure of a discovery has the failure type that its source gives.
- **A failed discovery or a missing stream fails the declaration.** As a wiring mistake does, it stops the whole run before any connection reads. The history records one failed attempt for each connection that failed. A `run()` rejects with the first failure. A watch tries a `transient` failure again on the back-off of its retries, with no limit, as it tries a failed install of its history (ADR 0043).
- **The history records a copy whose stream the run never described** (#9335). `DeclaredCopy` is a copy with its coverage, or a copy alone. The three sync histories record a copy alone by its declared name and modes, with `description` and `selection` NULL. A CHECK keeps the two NULL together.

## Considered Options

- **A required time limit that the host gives to the pipeline.** None of the leading tools asks the host. The pipeline owns when it waits.
- **No limit, as Meltano and dlt.** A server that stalls during discovery holds the run or the watch for good (#4206).
- **Go on with the catalog of the last run when a discovery fails, as Airbyte does.** elt keeps no catalog between runs, and a copy is configured only from the streams that its source describes now.
- **Record only the copies whose streams the run described.** A failure would lose the copies that it stopped, so a reader of the history could not see them.

## Consequences

- A host declares every copy at module load with no I/O: `new Copy(source.notes, …)` for a source whose streams are fixed, or `new Copy({ name: 'articles' }, …)`.
- `Source.discover` takes a signal. A host that lists the streams of a source gives one.
- A name that the source does not have fails the run with `Unknown stream: <name>`, and the history records it with no coverage.
- `readPassStatus` and the reader views show the failed attempt as any failed declaration.
- A host applies the warehouse declaration of each destination again (`rows: 'keep'`), since the coverage columns may now be NULL.

## Confirmation

- `packages/destinations/sqlite/src/sqlite-passes.test.ts`: "a source that does not describe its streams within ten minutes of the pipeline clock…", "a copy that names a stream its source does not have…" and "a watch tries a discovery that failed for a transient reason again…". write-test's `mutate.mjs` breaks the built `pipeline.js` four ways, and each break fails a test (CAUGHT): a limit of 5 minutes, a timeout with the source's failure type, a failure record that drops the copies whose streams were not described, and a watch that classifies a discovery failure by the history.
- `packages/destinations/postgresql/src/unfinished-passes.test.ts` and `packages/destinations/sqlserver/src/pass-status.test.ts`: "a copy that names a stream its source does not have…", on a real Postgres and a real SQL Server.
- The tests of `Connection.configure` in `packages/destinations/sqlite/src/index.test.ts` and `packages/sources/apple/reminders/src/reminders-source.test.ts`: a copy that names its stream with a forged object is configured with the source's own stream, and `Source.validate` still refuses a configuration that holds the forged one.
