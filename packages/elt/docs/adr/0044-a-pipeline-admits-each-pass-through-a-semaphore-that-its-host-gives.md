# A pipeline admits each pass through a semaphore that its host gives

Superseded in part on 2026-12-25 by [ADR 0062](./0062-a-source-says-whether-the-writer-of-an-upstream-is-there-and-the-time-of-a-stream-never-goes-back.md) for the name of the method and the type of its answer: a pass asks `upstream(stream)`, not `currentAsOf(stream)`. When it asks, with its permit held, stays.

Status: Accepted 2026-12-09 (backlog #2714).

Decision-makers: Ezz approved an admission on `Pipeline`, required, that every pass acquires in `run()` and in a watch, and two permits for the sync of Context Compiler (#2714, 2026-12-09). The session that built it chose from the evidence below where a pass takes its permit, what a stop and an escalated failure do to a pass that waits, and that refreshes of derived data take no permit.

Before this decision, nothing bounded the passes of a process. `run()` started the pass of each connection at once (`Promise.allSettled`), and a watch merged one loop for each connection with no limit (`interleave(…, Number.POSITIVE_INFINITY)`), so every connection that changed read at the same time. A bound inside one `Pipeline` would not help a host that builds one pipeline for each of its connectors, as Context Compiler does (`packages/connectors/connector/src/connector.ts`).

On 2026-12-07 the `sync watch` of Context Compiler ran the first load of each selected connector in one Node.js process. It held 1.9 to 2.3 GB of a heap of about 4.1 GB for minutes after it started, and died of heap exhaustion twice, at 21:10 and at 23:21 (#2714, condition #95). The research report `bounded-imports-2714.md` measured one pass of a Calendar-sized stream, 1,024,886 keys, with elt's test program of `snapshot-memory.test.ts`: the smallest heap that completes it is between 375 MB (fails) and 450 MB (passes), and the pass grows to 770 MB when the heap has room. A first load needs as much as a diff. Calendar, Mail, WhatsApp and Instagram loading at once in one heap was enough to reach the limit.

## Decision

1. **`Pipeline` takes a required `admission`, a `SemaphoreSlim` of `@zukhruf/async`.** It has no default. Each caller says how many passes may run at once: a host that gives one `SemaphoreSlim` to each of its pipelines bounds the passes of the whole process, and a pipeline with its own `new SemaphoreSlim(n)` bounds only its own.
2. **Each pass holds one permit, from before it asks its source how current each stream is until its sync history recorded how it ended.** `#pass`, through which every pass of `run()` and of a watch goes, acquires the permit first and gives it back when it returns or throws. The time that `currentAsOf` gives is thus the time at which the read starts, not a time before a wait. A run's wait for a retry (ADR 0043) holds no permit: the retry is a new pass, which asks again.
3. **A pass that waits for its permit has begun nothing.** The sync history records no attempt for it, and its source opens nothing.
   - A stop of the signal of `run()` during the wait rejects the run with the signal's reason, as a stop during a wait for a retry does (ADR 0043). An `EscalatedFailure` of another pass ends the wait too, and the run rejects with it (ADR 0037).
   - A stop of the signal of a watch during the wait ends the watch as a stop at any other wait does: with no error, and with no event for that pass.
4. **The permits go in the order that the passes asked for them.** `SemaphoreSlim` gives a permit that comes back to the first pass in its line, so a later pass never takes it first, and a connection whose source changes all the time cannot starve the others.
5. **A refresh of derived data takes no permit.** A refresh is not a pass: it reads the destination, not a source, and `DerivedRefreshes` already runs one refresh at a time for each pipeline (ADR 0003, ADR 0041). A failure that a watch records for a connection, such as a change signal that failed, and a check of the history take no permit either: they read no source.

The precedents:

- **Airbyte.** The platform caps the syncs that run at once: `MAX_SYNC_WORKERS` (default 10) and `WORKLOAD_LAUNCHER_PARALLELISM`, and its workload launcher "throttles job creation based on available resources". A sync that waits in the queue has not begun ([jobs](https://docs.airbyte.com/platform/understanding-airbyte/jobs), [configuring Airbyte](https://docs.airbyte.com/platform/operator-guides/configuring-airbyte)).
- **Dagster.** The `QueuedRunCoordinator` enforces "instance-level limits on run concurrency": a run waits in the queue until a slot is free, and only then a run launcher starts it ([run coordinators](https://dagster.io/docs/deployment/execution/run-coordinators)).
- **Temporal (TypeScript SDK).** `maxConcurrentActivityTaskExecutions` is a limit of slots in one worker process ([WorkerOptions](https://typescript.temporal.io/api/interfaces/worker.WorkerOptions)).

## Considered Options

- **An optional admission, unbounded when left out.** Unbounded is the state that exhausted the heap. A host that forgets the option would run unbounded with no sign of it, so each caller says its bound.
- **A limit inside one `Pipeline`, across its own connections only.** It does not reach across pipelines, and Context Compiler builds one pipeline for each connector, so it would bound nothing there. One pipeline for every connector would break the ownership of each import by one process.
- **A seam that hands each pass to a host's runner, such as a job of `@zukhruf/pool`.** It isolates a pass in its own process, but it needs a wire format for the outcome of a pass, and `Worker.run` of the pool takes no signal, so a stop kills the pass instead of cancelling it (#2714, step 3 and later). The admission does not block it: the pool's size can take the place of the permits later.
- **A gate at `Source.open` in each host.** It works around a gap of the orchestrator in each host, and a pass would record an attempt that waits.
- **A structural type, such as `{ acquire(options): Promise<Disposable> }`.** The cross-process `Semaphore` of `@zukhruf/mutex` has another API (acquire modes), so a structural type made for it does not exist yet. The type becomes wider when a host needs a second kind of semaphore.

## Consequences

- A host bounds the memory of its passes at about the number of permits times its largest pass, plus what each pipeline keeps while it waits. Context Compiler gives one `SemaphoreSlim(2)` to the pipeline of each connector (#2714, step 2).
- A pass can wait for a long time for its permit behind long passes of other connections, and a watch loads a change later by that time. The sync history shows the time a pass started, not the time it asked for its permit.
- A test or a program that runs several connections at the same time on purpose gives as many permits as it needs: one that waits in a pass for the pass of another connection deadlocks with too few.
- Every `new Pipeline(…)` gives `admission`. One process still shares one heap: a pass that exhausts it still ends the process and every pass in it. Isolation of each connector in its own process is step 3 of #2714.

## Confirmation

The tests are black-box, in `packages/elt/src/index.test.ts`, with a real `Pipeline`, the test sources of the file and its `MemoryHistory`. Each was red with each mutation below, applied in memory with `mutate.mjs` of coding:write-test, and green with the change.

- "an admission of one permit runs the passes of three connections one at a time, in the order they came, and each loads": at most one read runs at any time, and the history shows each pass begin and finish before the next begins.
- "two pipelines that share one admission of one permit never run their passes at the same time".
- "a run whose signal stops while a pass waits for its permit rejects with the reason, and the waiting pass begins no attempt and reads nothing".
- "an escalated failure of a pass ends the wait of a later pass for its permit: the run rejects with it, and the waiting pass begins no attempt".
- "a watch that stops while a pass waits for its permit ends with no error, and the waiting pass begins no attempt and reads nothing".
- "a watch with an admission of one permit keeps loading both of its connections, one pass at a time".

The mutations, each CAUGHT: no pass takes a permit (the code before this decision; all six tests failed); the permit is taken after `history.begin` (five failed); the permit is given back as soon as it is taken (five failed); a watch's stop during the wait rejects the watch; the run's stop does not end the wait; an escalated failure does not end the wait.

The existing tests give each pipeline as many permits as it has connections, so they keep their meaning. A test that runs connections side by side on purpose, such as "connections read side by side, so one connection's pass never waits for another's", deadlocks with fewer.

Sources: backlog #2714 and its condition #95; the research report `bounded-imports-2714.md` (2026-12-09); `SemaphoreSlim` of `@zukhruf/async` (`packages/async/src/semaphore-slim.ts` in zukhruf); ADRs 0003, 0037, 0041 and 0043.
