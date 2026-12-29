# elt

A user wants the data of their apps and services in one store that SQL can read. elt copies that data: a source reads an upstream, and a destination keeps each stream as a table. The pipeline starts the copies. It also keeps derived datasets in step with what the copies load, for example the text of each stored file.

## Language

**Source**:
The code that reads one upstream and gives its streams.
_Avoid_: Connector (a host sets up connectors), provider, integration

**Upstream**:
The system that a source reads, for example the store of an app, an API or a database.
_Avoid_: Origin (a web source uses origin for a website), backend

**Destination**:
The store that keeps what the copies load, for example one SQLite file.
_Avoid_: Sink, warehouse (eca uses warehouse for the data its conditions read), target (a target is one table of a destination)

**Copy**:
One stream of a source into one target of a destination, as a host declares it: the name of the stream, the target and the modes. It keeps nothing that the stream's schema decides.
_Avoid_: Sync, job, replication

**Copy configuration**:
A copy's modes resolved against the stream of its name that the source discovers at the start of a run, the configured stream of Airbyte, of the type `CopyConfiguration`: a key, a cursor or a dedup policy that the copy leaves out takes the stream's own. The read and the load take it. `Connection.configure(catalog)` gives each copy of a connection with its configuration, a `ConfiguredCopy`, and lists apart each unconfigured copy, whose stream the catalog does not have or does not support its sync mode: that copy fails alone, as config. A `ConnectionCopy` is a copy with its connection, before any configuration: derived datasets find in these the copies that make what they read.
_Avoid_: Bound copy, resolved copy

**Sync mode**:
The pair of modes that a copy selects, as the [sync modes of Airbyte](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes): `syncMode` (`full_refresh` or `incremental`) tells how the source extracts, and `destinationSyncMode` (`append`, `overwrite`, `append_dedup` or `overwrite_dedup`) tells how the destination loads. A copy with no modes is `full_refresh` with `overwrite`.
_Avoid_: Write disposition (dlt's word), load strategy

**Dedup policy**:
The rule that a deduplicating copy (`append_dedup` or `overwrite_dedup`) uses on a conflict of its key, of the type `DedupPolicy`: `cursor_newer` keeps the row with the higher cursor, and `replace` keeps the newest extraction. A copy with no `dedupPolicy` uses `cursor_newer`, or `replace` for a stream with `sourceDefinedCursor`.
_Avoid_: Merge strategy, conflict resolution, deletion policy (a deletion policy is for the vanished keys of a snapshot stream)

**Connection**:
The copies of one source into one destination, as Airbyte's connection is. Its name is the consumer group of its copies' checkpoints.
_Avoid_: Integration, pipeline

**Pipeline**:
The orchestrator of one or more connections. It starts the passes, and it keeps each derived dataset in step with what they load.
_Avoid_: Job, DAG, workflow

**Pass**:
One read of a connection over the copies that it selected, and what each copy loaded.
_Avoid_: Sync, run (a run has one pass of each connection), batch

**Unrecorded pass**:
A pass whose end the sync history does not hold: the history could not record its start or its end, or the pass itself threw. The pass channels publish it as a `PassUnrecorded` ([ADR 0056](./docs/adr/0056-each-pass-that-starts-ends-once-also-when-its-history-cannot-record-it.md)).
_Avoid_: Failed pass (a pass whose copies failed, which the history records)

**Admission**:
The permit that each pass takes from the pipeline's `admission` semaphore before it begins, and gives back when it ends. A host gives one semaphore to several pipelines to bound the passes that run at once in its process ([ADR 0044](./docs/adr/0044-a-pipeline-admits-each-pass-through-a-semaphore-that-its-host-gives.md)).
_Avoid_: Concurrency limit, throttle, lock

**Run**:
One call of `pipeline.run()`: one pass of each connection, with refreshes in the background at each commit, then one more refresh of each derived dataset.
_Avoid_: Sync, execution

**Watch**:
One call of `pipeline.watch()`: a pass each time that a source tells of a change, until the signal aborts.
_Avoid_: Subscription, daemon, poll

**Watch event**:
What a watch gives to its host, of one of two kinds: a pass (`kind: 'pass'`), or a dataset failure (`kind: 'refresh'`). The type is `WatchEvent`, and a host narrows it on `kind`.
_Avoid_: Message, notification, update

**Clock**:
The source of the time and the timers of a pipeline. The caller gives it to the pipeline: an app gives `globalThis`, and a test gives a fake clock that the test moves. The pipeline gives it to its sources and its destination on each call.
_Avoid_: Timer (a timer is one wait that the clock starts), scheduler, time provider

**Commit**:
Rows that a destination made durable. A pass can make many commits.
_Avoid_: Save, write, flush

**Position**:
`<epoch>:<number>`: the last commit of a closed load, when no other load has commits before and after it. A load is a pass of a connection or a refresh of a derived dataset. A reader at a position sees no part of a pass.
_Avoid_: Offset, cursor (eca keeps a cursor), checkpoint

**Epoch**:
The id that names the numbering of a destination's store. A store that is made again has a new epoch, and its numbers start again.
_Avoid_: Generation, version

**Numbering**:
The commit numbers of a store as one snapshot reads them: the epoch, `min_valid` (the oldest position that a reading reads exactly), the high-water mark, and the positions between them.
_Avoid_: Version (a version is a row of a table or of its history), log

**High-water mark**:
The highest commit number at or below which each number is a commit that the snapshot sees, or one that rolled back. A store that writes one transaction at a time has its newest commit as its mark.
_Avoid_: Newest commit (in a store that commits in parallel, a commit with a higher number can end first), watermark

**Host**:
The program that makes a pipeline and starts its runs or its watch, for example the CLI of Context Compiler.
_Avoid_: App (in Context Compiler, an app is a macOS application), runner

**Stream**:
One kind of record that a source gives, with its schema, key and declarations, for example the notes of Apple Notes.
_Avoid_: Table (a table is a target), collection, entity

**Discovery**:
A source's description of its streams as they are now, the discover of Airbyte: `Source.discover({ signal })` gives a `Catalog`. The pipeline asks for it at the start of each run and each watch, within 10 minutes, and configures each copy with the stream of its name.
_Avoid_: Introspection, schema read

**Target**:
The stored object of a destination that one copy loads, for example one table.
_Avoid_: Sink, table (a target of a different destination can be a file)

**Reader view**:
The view that readers query for the rows of one target, with the name that the host gives in `destination.table(name)`. It shows the columns of the stream and `loaded_at`, now and as of a position, and hides the internal columns of the destination ([ADR 0028](./docs/adr/0028-a-host-names-each-relation-that-readers-query-once.md)).
_Avoid_: View (a view is a derived dataset), raw table (the reader view is over it)

**Writer**:
The copy that owns a target: its `id`, or the source identity and the stream name for a copy with no `id`. A target has one writer.
_Avoid_: Owner claim, producer

**Stage**:
The open load of one stream into its target in a pass, of the type `Stage`. What the copy applies between two commits becomes durable and visible together at `commit()`, or not at all. `discard()` drops what the copy applied after the last commit.
_Avoid_: Transaction (a stage has many commits), buffer, batch

**Checkpoint**:
The state of a source that a copy committed with the rows before it. The next pass resumes from it. It is a checkpoint of `@zukhruf/checkpoint`, which the destination keeps on the load's connection ([ADR 0038](./docs/adr/0038-a-copys-checkpoint-is-a-partition-of-a-consumer-group-kept-by-the-destination-and-a-commit-writes-the-stage-in-its-transaction.md)).
_Avoid_: Cursor (a cursor is one field of a record), bookmark, offset, checkpoint store (the destination keeps it)

**Consumer group**:
The reader whose checkpoints a run claims and commits, as Kafka's `group.id`: the connection, by its name, or a computed dataset, by its name. Renaming a connection starts its checkpoints over.
_Avoid_: Owner, job

**Checkpoint stream**:
What a copy reads, as the key of its checkpoints names it: the copy's id, the source identity, the location of the target and the selection of the copy. A copy whose input changes identity has a new checkpoint. The checkpoint stream of a computed dataset is the SHA-256 of what the dataset declares of its tables, so a changed declaration starts with no position ([ADR 0046](./docs/adr/0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md)).
_Avoid_: Binding, fingerprint (a fingerprint names a record or a group)

**Partition** (of a checkpoint):
The part of a checkpoint stream that one claim owns: the scope of a partition of a partitioned stream, or `'0'` for any other stream.
_Avoid_: Shard, space

**Position**:
What a partition's checkpoint holds. For a copy, `CopyPosition`: the source's state, whether the partition is reloading, and the declarations of its stream. A claim whose stored declarations differ fails the copy with `StreamChangeError`. For a computed dataset, in its partition `'0'`, the position of its last refresh that ended `current`: `{ fingerprint, reads, inputs, outputs }`: the rule's fingerprint and the columns that it reads, the identity, epoch and mark of each input that it read, and of the relations of the dataset after its last write. elt claims and commits both kinds ([ADR 0046](./docs/adr/0046-a-computed-refresh-keeps-a-consumer-position-over-the-change-log-of-its-inputs.md)).
_Avoid_: Offset, binding

**Map state**:
The keyed values of one name in a partition, such as the groups of a grouped snapshot, which an extract reads and changes through `PartitionStates`; the next STATE commits only the changed keys.
_Avoid_: Space, keyed entries

**Fenced**:
A run whose claim a newer claim or a reset took: its next commit throws `CheckpointFencedError` and writes nothing, and its copy ends cancelled.
_Avoid_: Busy, locked, lease

**Shape**:
The fields of a stream with their types, and its declarations. The descriptions are not part of it.
_Avoid_: Schema version

**Shape** (of a field):
What a value of one field is, apart from whether the field may be null, its constraints and its description: a scalar, a list, a struct or an open object, of the exported type `Shape`. `schemaColumns` gives the shape of each field as `SchemaColumn.shape`, and `accepts(value)` tells whether a value that is not null has the shape (#10098).
_Avoid_: Column type (each destination selects its own), format (a format is one kind of scalar)

**List**:
A shape whose value is an array of items of one shape, of the class `ListShape`. The item can have any shape, also a list. An item is null only where the schema of the items says so, and that is part of the shape.
_Avoid_: Array column, repeated field

**Struct**:
An object that has exactly the fields that its schema declares, of the class `StructShape`. The schema gives at least one property and requires each of them. A field of a struct can have any shape, and it is null only where its own schema says so.
_Avoid_: Record (a stream gives records), open object (its keys are not declared)

**Open object**:
An object whose keys its schema does not know, of the class `OpenShape`: the schema has the type `object` and no `properties`. Its values can be any JSON, and its spelling is `json`.
_Avoid_: Struct (its fields are declared), map (a map is a list)

**Map**:
A list whose items are structs of a key and a value, for example `struct(key text, value integer)[]`. No keyword marks it, so elt checks it as any other list of structs and does not refuse a key that comes twice.
_Avoid_: Open object, dictionary, map state (the keyed values of a partition)

**Spelling** (of a shape):
The one line that names the shape of a field, which two shapes share only when they are the same: `text[]`, `decimal(19,4)`, `struct(city text, floor integer?)`. A `?` follows an item or a struct field that may be null, and the fields of a struct are sorted by name. `changedShapes` compares the spelling that a destination recorded of a list, a struct or an open object with the declared one ([test](./src/nested-fields.test.ts)).
_Avoid_: Type name, signature, fingerprint (a fingerprint names a record or a group)

**Declared levels**:
How many levels of lists and objects the shape of a field declares, as `declaredLevels`: 0 for a scalar, 1 for an open object, one more than its item for a list, and one more than its deepest field for a struct. The values of an open object can nest deeper than it declares. A store that reads fewer levels cannot hold each value of the shape, so the SQL Server destination refuses a field that declares more than [128](../destinations/sqlserver/src/sql-server-column.ts).
_Avoid_: Depth (a value has a depth, which an open object does not declare)

**Canonical JSON text**:
The text that `json(value, field)` of a shape gives for a value, as [RFC 8785](https://www.rfc-editor.org/rfc/rfc8785) defines it: the keys are sorted at every depth, so equal values are equal text. It refuses a string with a lone surrogate, a value that nests deeper than 1,000 levels, and an object with two keys that become one when the store spells them in its own way, as `json(value, field, text)` lets it.
_Avoid_: Serialized value, JSON string (a JSON string is one scalar of JSON)

**Evolve**:
The destination changes a stored target in place to the new fields of its stream, and keeps its rows. In the SQL destinations, SQLite, Postgres and SQL Server, a column that the stream no longer has is not dropped: it stays in the target as a kept column ([SQLite test](../destinations/sqlite/src/kept-columns.test.ts), [Postgres test](../destinations/postgresql/src/kept-columns.test.ts), [SQL Server test](../destinations/sqlserver/src/kept-columns.test.ts), #10386).
_Avoid_: Migrate, rebuild

**Kept column**:
A column that a target stores and its stream no longer has, other than the destination's own columns, such as `loaded_at`. `keptColumns` gives the kept columns by their stored names, in stored order ([test](./src/kept-columns.test.ts), #10386).
_Avoid_: Dropped column (the target still stores it), internal column (the destination's own)

**Returning column**:
A column that the stream declares and the target stores, but that the stored reader view does not show, because the target kept it while the stream did not have it. `keptColumns` gives the returning columns by their declared names, and gives none when no reader view is stored ([test](./src/kept-columns.test.ts), #10386).
_Avoid_: New column (the target does not store it yet), kept column (the stream does not have it)

**Reload**:
A stream, or some of its partitions, starts again in a hidden target of a SQL destination. When the stream ends with no failure and the target fits the stream, the reloaded rows replace the earlier ones in the target by difference: a row that did not change stays. In a reload of the whole stream, a target that does not fit is swapped for the hidden target; a reload of some partitions never swaps, and fails instead ([SQLite](../destinations/sqlite/src/sqlite-writer.ts), [Postgres](../destinations/postgresql/src/postgres-writer.ts), [SQL Server](../destinations/sqlserver/src/sql-server-writer.ts)).
_Avoid_: Refresh (a refresh is for a derived dataset), backfill

**Hidden target**:
The target that a reload commits into, which readers cannot see. When the stream ends with no failure, `complete()` of the stage ends the reload: a target that fits takes the rows of the hidden target by difference. In a reload of the whole stream, the hidden target takes the place of a target that does not fit or is missing. A reload that fails stays hidden, and the next run continues it from its checkpoint. The destination drops a hidden target that no checkpoint continues ([ADR 0024](./docs/adr/0024-a-reset-of-a-partition-reloads-it-into-a-hidden-target.md)).
_Avoid_: Shadow table, staging table, temporary table

**Snapshot stream**:
A stream with no change feed whose source compares each complete scan with the snapshot in its checkpoint.
_Avoid_: Full scan stream, polling stream

**Deletion cursor**:
The value of the cursor field of a copy at which the upstream deleted a row. A deletion of a `cursor_newer` copy carries it, and it competes with the records of its key as a record's cursor does.
_Avoid_: Version (the word of a host's rows), tombstone version

**Deletion policy**:
The rule that gives each vanished key of a snapshot stream a verdict: deleted, unknown or expired.
_Avoid_: Retention policy (a retention is one kind)

**Iterable source**:
A source whose streams read the rows that the host gives at each pass, as an iterable, with no source subclass of the host.
_Avoid_: Push source (a push source puts rows in a queue, and elt pulls them), memory source, resource (a resource is a stream)

**Tombstone**:
A change of an iterable source's `changes` stream that tells of a row that the host deleted: `{ deleted: key, version }`, of the type `IterableTombstone`. It loads as a deletion whose deletion cursor is its `version`, so a tombstone older than the stored row deletes nothing ([ADR 0033](./docs/adr/0033-a-host-loads-the-rows-it-holds-through-an-iterable-source.md)).
_Avoid_: Delete marker, soft delete (the row goes from the target)

**Partition**:
One part of a stream that a source reads apart, with its own checkpoint, for example one Search Console property.
_Avoid_: Shard, slice

**Read context**:
What a source opens for one read of all the streams of a pass, so that they tell of the same moment, for example a read transaction.
_Avoid_: Session, snapshot (a snapshot is the state of a snapshot stream)

**Check**:
One look of a watch at its upstream. A check that finds no change makes the unchanged streams current as of that check.
_Avoid_: Poll, heartbeat

**Gauge**:
A value that a change signal reads at a moment, for example the `data_version` of a SQLite file, as the `Gauge` of `@zukhruf/async` that elt exports. `value(check)` reads it at most one time in a check. A changed value tells the watch that its streams changed. A gauge opens what it reads in its first read, and a gauge that holds a native resource is disposable, so the pipeline disposes it when the watch stops ([ADR 0020](./docs/adr/0020-a-source-gives-its-change-signals-and-a-failed-signal-fails-only-its-streams.md)). A gauge of something that can be unavailable is a target gauge.
_Avoid_: Probe, version (a version is a row of a table or of its history), watcher

**Target gauge**:
A gauge of something that can be unavailable, such as a folder that a person can remove, as the `TargetGauge` of `@zukhruf/async` that elt exports (#10397). It reads `undefined` while its subclass calls the error of the read unavailable, so a folder that goes away or comes back is a changed value; any other error fails the gauge. Its target is what the gauge reads, not the target that a copy loads ([example](../sources/local/directory/src/folder-presence.ts)).
_Avoid_: Store gauge (what it reads is not always a store), optional gauge, health check (a health check does not read a value)

**Change signal**:
A gauge that a watch reads at each check, the streams that it tells about, and the interval and timeout of its checks. A source declares its change signals, and a failed change signal fails only its streams.
_Avoid_: Probe, watcher, signal (a signal aborts a call)

**Current as of**:
When a stream last agreed with its upstream: the start of its last successful pass or a later check, and never later than when its source says the upstream was last current. It is a watermark: it never goes back.
_Avoid_: Freshness, last sync, updated at

**Live, periodic, stopped**:
What a source knows of the writer of an upstream, of the type `Upstream`. A live upstream is current at each read. A periodic one is written or fetched only at times. A stopped one is written only by an app that does not run, and the answer names that app. The sync history keeps the last recorded answer of each stream, and the pass channels publish a changed one as an `UpstreamChanged` ([ADR 0062](./docs/adr/0062-a-source-says-whether-the-writer-of-an-upstream-is-there-and-the-time-of-a-stream-never-goes-back.md)).
_Avoid_: Idle, offline, paused (a pipeline pauses, an app stops)

**Sync history**:
The record of each pass of a pipeline, its declared coverage and its outcomes, for example `SQLiteSyncHistory`.
_Avoid_: Log, job history

**Coverage**:
What a source says a pass over one stream asks the upstream for, from its configuration. It is the configured scope, not what the pass found.
_Avoid_: Range, completeness

**Failure type**:
Whose a failure is to fix: `config` when only the user can fix it, `transient` when it heals by itself on a later try, such as a lost connection, and `system` for each other failure, most often a bug ([ADR 0043](./docs/adr/0043-a-transient-failure-is-retried-by-run-and-by-a-watch-and-a-system-failure-fails-at-once.md)). `fileSystemFailureType(error)` gives `config` for a file-system error with the code `EACCES`, `EPERM` or `EROFS`, and `undefined` for every other error, whose type the caller decides ([ADR 0058](./docs/adr/0058-the-code-of-a-file-system-error-gives-its-failure-type-in-one-function-that-elt-exports.md), [test](./src/file-system-failure-type.test.ts)).
_Avoid_: Error class, severity

**Stored file**:
A source's file that a copy gave to a file storage. The storage keeps the bytes, as `LocalFiles` does, or only names the original where it is. A row names it by its ref, and a reader opens it through that storage.
_Avoid_: Attachment (an app's word; a stored file can be any file), blob

**Ref**:
The text that names a stored file in its file storage. Only that storage resolves it: `open(ref)` gives a path, and `head(ref, length)` gives the first bytes. For `LocalFiles`, it is the path of the file relative to its folder. For a database file storage, it is the SHA-256 of the scope, a slash, and the name of the file. In both, the SHA-256 of the bytes and the short source extension name the file. A storage that leaves the originals in place has no copy to name, so its ref names the state and the path of the original.
_Avoid_: Path (a ref is not a path that a reader can open itself), id

**Database file storage**:
A file storage that keeps each stored file in a table of the database of a destination, in chunks of at most 4 MiB, for example the storage that `SQLiteDestination.files()` gives. Its `open(ref)` gives a temporary copy. `DatabaseFiles` is its template class.
_Avoid_: Blob store, file column, chunk table (the chunk tables of `blob().from(file)` were removed)

**Derived dataset**:
Data that the pipeline keeps in step with what its copies load, and that it can always make again from that data (Kleppmann's derived data; Estuary calls it a derivation).
_Avoid_: Materialization (Estuary and Dagster use it for a write to a destination), hook, auxiliary data, view (a view is one kind of derived dataset), index

**View**:
A derived dataset that its store computes on each read, from SQL, as a dbt model that is materialized as a view.
_Avoid_: Reader view (a copy makes a reader view over its own table), materialized view

**Computed dataset**:
A derived dataset that a rule computes on write: one output for each key, as a dbt model that is materialized as a table.
_Avoid_: Cache, index, materialized view

**Composite dataset**:
One declaration that makes many derived datasets, its members, for one job, for example a vectorizer. The pipeline refreshes the members in order, after the datasets that one of them reads, and a composite fails as one dataset: the first member that fails stops the members after it, which are skipped.
_Avoid_: Group, pipeline (a pipeline holds the copies too), derived dataset (a composite has no refresh of its own)

**Member**:
One derived dataset of a composite dataset. It has its own name, its own relations and its own row of `derived_status`.
_Avoid_: Child, step (a step of a connection is a copy), part (a part is a row of a table rule)

**Lineage**:
What a derived dataset was made from when its last refresh ended: the names of the relations that it reads itself, and a fingerprint of its definition and of all that is below it. The pipeline records it. It is not known while a refresh of a changed dataset has not ended, and when the store cannot tell. The fingerprint alone is not known while the dataset keeps a row that another definition may have made. The lineage also keeps which definition last took the dataset to make it, and the id of its claim, which readers do not see.
_Avoid_: Status (the status tells how the last refresh ended), dependency list

**Claim**:
The right of a run to write one derived dataset, from its first refresh of the dataset until the run ends or another definition takes the dataset, or one below it that the run claimed too. Each transaction that writes the dataset checks it first. A refresh gets it as `trigger.claim`, of the class `Claim`. The claim of a partition of a checkpoint stream is another one: see Fenced.
_Avoid_: Lock (nothing is held between two transactions), lease (a claim has no time limit)

**Taken dataset**:
A derived dataset that a later run with another definition claimed after this run did. The later run wins: this one writes no more to it and does not take it back, and fails the dataset with a `TakenError`, which no derived status tells. Runs of one definition take nothing from each other.
_Avoid_: Lost, locked, conflict, fenced (a copy is fenced)

**Refresh**:
The pipeline brings one derived dataset in step with the commits, after the derived datasets that it reads. Each commit of a copy asks for one, so a refresh can run while a copy loads, and it reads only what committed. A refresh makes again only what changed. A clear also asks for one, which makes nothing: it only removes what the dataset made of the rows that went.
_Avoid_: Rebuild, recompute, sync, update

**Skip**:
The pipeline does not refresh a derived dataset, because a dataset that it reads failed, directly or through other skipped ones. The dataset keeps its data, its derived status names the failed dataset, and it refreshes when that one recovers. When the failed dataset is a taken one, the derived status stays as it is. It is no dataset failure.
_Avoid_: Wait (a dataset waits for a relation that is not there yet), fail, pass over (a refresh for a commit passes over a failed dataset)

**Derived status**:
What the refreshes of one derived dataset left, which readers see in `derived_status`: `waiting`, while a relation that it reads is not there, `refreshing`, `current`, `failed` or `skipped`, with `as_of`, the time that the last refresh which ended began to read, and the counts and the rule of a computed dataset. A dataset is complete when it is current and, for a computed dataset, no row failed and none is pending. The datasets of a store are complete when there is at least one and each one is complete, so a store with nothing built is not complete.
_Avoid_: Health, freshness (freshness is how current a stream is)

**Dataset failure**:
A failure of a derived dataset itself, for example SQL that its store refuses. It fails only its dataset: the derived status shows `failed`, except of a taken dataset, the datasets that read it are skipped, the others still refresh, and the refresh after the next pass tries it again. A watch gives it as a `DatasetFailure` when the dataset starts to fail, and once more when the dataset is taken. A run rejects with it at its end, as itself: a `DerivedDatasetError`, or a `DerivedDatasetsError` when more than one dataset failed. A clear rejects with the same errors, but skips no dataset and tries none again.
_Avoid_: Crash, error (a rule failure is also an error)

**Escalated failure**:
A failure that no bulkhead of the pipeline holds, after the `Escalate` of Akka: the side that raised it, such as a document parser, wraps its error in an `EscalatedFailure`, because the host must act on it, for example start again on newer code. It fails no row, no dataset and no copy. The run or the watch rejects with it as itself.
_Avoid_: Fatal error, panic, crash

**Rule**:
The class that turns each input of a computed dataset into its output, for example the text of a file or the vector of a listing. The caller gives the rule.
_Avoid_: Transform, mapper (a mapper changes records while they load), function. eca's rule is a different word, in a different context

**Rule column**:
A column that a rule adds to each output, with its kind: `text`, `blob`, `integer` (a safe integer) or `vector` (a `Vector` of `@zukhruf/vectors` with a fixed number of dimensions). The kind sets the type of the value, and each destination keeps each kind in its own form.
_Avoid_: Field (a stream has fields), output column (the dataset adds its own columns too)

**Declared index**:
An index that a computed dataset declares on one of its tables, of the type `DatasetIndex`: an ordinary index over key columns, or a vector index over one vector column with its metric (`cosine`, `euclidean` or `dot`). The destination makes it at each refresh and drops it when the declaration no longer has it, so an index of another name, such as a person's own, stays.
_Avoid_: Hook, post-hook (dbt's word), physical property (SQLMesh's word for more than indexes)

**Input**:
What a rule reads from one row that a copy loaded.
_Avoid_: Source (a source reads an upstream), record

**Key**:
The name of an input and of its output, for example the ref of a stored file.
_Avoid_: Id, primary key (the loaded row has its own primary key)

**Output**:
What a rule made of one input: a value, nothing to keep (empty), a rule failure, or nothing because the input was gone.
_Avoid_: Result, row (the dataset keeps the output in a row)

**Rule identity**:
What made an output, for example the parser of a format or the model. The dataset makes an output again when its rule identity changes.
_Avoid_: Version

**Unidentified input**:
An input whose rule identity the rule cannot tell now, for example a file on an unplugged disk whose format its first bytes name. The rule answers with an `UnidentifiedInput`. A stored computed or empty output of the same input stays while the rule did not change and no other rule wrote it.
_Avoid_: Missing input (an input that is gone has no row), unsupported input (the rule does not handle it)

**Output address**:
The input hash and the rule identity of an output. An output is a function of its address, so a stored computed or empty output answers every key whose input has that address; a failed one answers none.
_Avoid_: Cache key, fingerprint

**Rule failure**:
A rule that failed on one input, or a value of one output that the store refuses, for example a NUL in a key of Postgres. The output records why, and the load continues.
_Avoid_: Dataset failure, dead letter, error row

**Row rule**:
A rule that makes the output of one loaded row from that row alone, with a plain synchronous function, of the class `RowRule`. It names the kind of each column that it reads, and the columns that make the key.
_Avoid_: Map function, one-row rule, scalar function (a function of SQL)

**Table rule**:
A rule that gives one or more parts for one input, for example the chunks of a text, as a table function of SQL gives rows. The dataset keeps one output for each key, and the parts of the output beside it.
_Avoid_: Splitter, set-returning function (a function of Postgres), multi-output rule

**Part**:
One of the rows that a table rule gives for one input, in order. It has the values of its content columns and of its place columns. Its `seq` is its order in the input, from 0.
_Avoid_: Chunk (a chunk of `@eltjs/chunking` is one kind of part), child row, item

**Content column**:
A column of a part that tells what the part is, for example the text of a chunk and its count of tokens.
_Avoid_: Value column, data column

**Place column**:
A column of a part that tells where the part is in its input, for example the offsets of a chunk.
_Avoid_: Metadata, position (a position is a commit of a destination), offset
