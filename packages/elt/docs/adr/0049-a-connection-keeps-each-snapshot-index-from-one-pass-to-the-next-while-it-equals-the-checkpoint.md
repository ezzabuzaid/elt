# A connection keeps each snapshot index from one pass to the next while it equals the checkpoint

Amended on 2026-12-21 (#9474): the index of `diffGroupedSnapshot` follows the same rule, so the last consequence below no longer holds. A claim holds a grouped index beside the index of `diffSnapshot`, and the two share the states of decision 3: a fill or a state of either diff makes the claim ahead, and its commit makes both mirrored. `SnapshotIndexes` keeps both under the one fence of decision 2. `resumeGroupedSnapshot` gives the grouped index of a `ClaimedStates` as a loan: its caller still disposes of what it gets with `await using`, as before, but that disposal leaves the index open, and the claim keeps it or closes it when the pass ends. `diffGroupedSnapshot` with a `ClaimedStates` takes only the index that `resumeGroupedSnapshot` gave for it, and throws a `TypeError` for any other, since the claim could not tell whether a state of that diff left its own index behind the checkpoint. A no-change pass of a watch of Dia's `historyVisits` and `historyItems` over a synthetic History of 95,000 visits and 30,000 URLs took about 405 ms of CPU, against about 800 ms before; a pass of its own `run()` stays at about 750 ms, as each `run()` keeps nothing for the next. The grouped tests of `packages/elt/src/snapshot-index.test.ts` confirm it: a no-change pass, changes and deletions over three passes, a pass after another pipeline committed or reset the checkpoint, and a pass after a refused commit; on the code before the amendment the three that assert a kept index fail with `snapshot: 'read'`.

Status: Accepted 2026-12-19 (backlog #7607).

Decision-makers: Ezz chose on 2026-12-19 to remove the snapshot download first ("snapshot index first", #7607): "a no-change pass reuses the snapshot this process already read or wrote instead of downloading it again, fenced by the checkpoint so a pass of another process forces a full read; measure the heap before shipping". The session that built it chose the scope of the kept indexes, the fence and the states of an index from the evidence below.

[ADR 0045](./0045-a-snapshot-pass-keeps-its-snapshot-in-a-sqlite-index-and-a-whole-scan-commits-a-state-every-10000-changes.md) put the snapshot of a diff in a SQLite index that `diffSnapshot` filled from the map states `snapshot` and `snapshot:listed` at the start of each extract and disposed of at its end. So each pass downloaded the whole snapshot, also when the same process had written it in its previous pass. A no-change pass of Apple Calendar (11 streams, 3.44 M snapshot values) made 371 sequential round trips to Postgres, and 192 of them were pages of that download. At 100 ms per round trip the pass took 77.8 s, and at 100 ms and 4 MB/s it took 237 s, of which the pages took 183 s (research report `no-change-round-trips`, 2026-12-19).

Apache Flink's local recovery has the same problem and answer: a task keeps a local copy of its state beside each checkpoint, and on recovery it reads that copy when it is known to match the checkpoint, and the remote copy in every other case.

## Decision

1. **The passes of one connection keep its snapshot indexes.** `SnapshotIndexes` (`src/core/snapshot-indexes.ts`) holds an index for each stream and partition of the connection. `run()` makes one for the attempts of each connection, so a retry uses it. A watch makes one for each connection, so each pass uses it. Each is disposed when the attempts or the watch of its connection end. A connection has one destination, so an index never meets the checkpoint of another store.
2. **The claim fences the kept index.** An index is kept with the epoch of the claim that committed it and the id of that checkpoint. A claim takes the index only when its epoch is the next one and it read that checkpoint. A claim and a reset each take the next epoch (checkpoint ADR 0019), so the next epoch means that no other claim or reset came between, and the same id means that the last commit was the one that the index equals. In every other case, such as a pass of another process, a reset, a clear, a fresh target or a first pass, the claim disposes of the kept index, and the diff fills a new one from the store as before.
3. **The map states of a claim hold its index.** The pipeline gives each incremental extract a `ClaimedStates` as its `states`. Only a snapshot diff changes the map states of a snapshot. It writes each state of its index into them before the `STATE` that commits it, so the index is the committed snapshot with the uncommitted changes of the claim over it. A `ClaimedStates` has three states. An index is unfilled when no diff asked for it, ahead when the diff made a state of the index that no commit saved yet, and mirrored when it equals the checkpoint of an id. A fill and each state of a diff make it ahead, and each commit of the claim makes it mirrored. When the pass ends, a mirrored index goes back to `SnapshotIndexes`, and an index that is ahead is disposed of. So a pass that fails after a `STATE` committed keeps the index of that `STATE`, and a pass whose commit failed, or whose `STATE` never reached a commit, leaves no index.
4. **A diff of a claim uses one index.** A source that diffs a scan in several calls of one extract gives each call the same index, which holds what the calls before it wrote. Before this decision, each call filled its own index from the map states, which gave the same content.
5. **A read outside a pipeline fills its own index.** `diffSnapshot` uses the index of a `ClaimedStates`. With other `states`, such as a claim that a test makes and gives to `Source.read`, it fills an index and disposes of it at the end of the extract, as before.

## Considered Options

- **A difference that the destination computes (#7741).** It removes the download in every process, also the first pass, but it moves the diff into each destination. It stays open.
- **One cache for the whole process, keyed by consumer group, stream and partition.** Two stores in one process can have a partition of the same name at the same epoch and checkpoint id, so the fence of one would accept the index of the other.
- **One cache for each `Pipeline`, across calls of `run()`.** A pipeline has no end, so its indexes would stay until the process exits. A host that runs one pass for each process gains nothing either way.
- **Count the `STATE`s of the diff from the checkpoint that the claim read.** A source can commit a `STATE` of its own in the same extract. When its commit succeeds and the commit of the diff's `STATE` fails, the count matches a checkpoint that does not hold the diff's changes.
- **A token of the index in a map state, written with each `STATE` and read at each claim.** It would also catch a store that another process wiped and filled to the same epoch and id. It costs a read of the store at each claim, and the scope of decision 1 already keeps the stores apart.
- **Find the index through an ambient context (AsyncLocalStorage) or a registry of claims.** The index would reach the diff by a path that the reader of the code does not see. The `states` that the pipeline gives the extract carry it.

## Consequences

- A no-change Calendar pass of a watch at 100 ms makes 178 round trips in 39.2 s, against 371 round trips in 77.4 s for the first pass of the same watch, which fills its indexes. At 100 ms and 4 MB/s the pass takes 40.7 s, against 234.8 s. No page of the snapshot is read. The first pass of each `run()` and of each watch still downloads the snapshot.
- The kept indexes are in SQLite, not in the heap of V8. Eleven indexes of 3.44 M keys in total: RSS 174 MB while they are kept, against a peak of 146 MB when each is disposed after its diff, as before; the heap of V8 stays at 5 MB in both. Two hundred indexes of 100 keys: about 0.23 MB of RSS each. Each stream with a snapshot keeps its index for as long as the watch runs.
- The index of a partition that the source no longer lists stays until the run or the watch of its connection ends.
- A store that another process wiped and filled again to exactly the epoch and the checkpoint id that the fence expects, between two passes of a watch, would pass the fence. Stored data is disposable, and the fix for old output is a fresh run: a watch that starts again after the wipe keeps nothing.
- A `diffGroupedSnapshot` still fills its index from the store at each extract: its caller owns the index that `resumeGroupedSnapshot` gives (ADR 0045, decision 2).
- A pass with nothing to load still commits each stream, five round trips for each stream (#7607).

## Confirmation

- `packages/elt/src/snapshot-index.test.ts`, in a real `Pipeline` that watches a source of `diffSnapshot` into a destination whose checkpoints are a `CheckpointStore` over SQLite, where SQLite's authorizer counts each statement that reads the values of the map states:
  - a second pass with nothing changed reads no snapshot and loads nothing;
  - changes and deletions across three passes load the same rows as a pass that reads the snapshot, and the second and third passes read none;
  - a pass after another pipeline committed the checkpoint reads the snapshot again and loads nothing that the other pipeline loaded;
  - a pass whose commit the destination refused leaves no index, and the next pass reads the snapshot and loads the record of the refused commit;
  - a pass of 25,000 new items that fails after its first `STATE` keeps the index of that `STATE`, and the next pass reads no snapshot, loads the other 15,000 items once and deletes the 5 that vanished.

  On the code before this decision the four tests that assert a kept index fail with `snapshot: 'read'`, and the counts and rows are the same.

- The harness of the research report `no-change-round-trips`, run as a watch of the Calendar source at full volume in one process, through a proxy that adds 50 ms each way, gives the numbers of the first consequence.
