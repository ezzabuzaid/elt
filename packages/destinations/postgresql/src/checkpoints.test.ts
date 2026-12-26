import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Latch, SemaphoreSlim, untilAborted } from '@zukhruf/async';
import { CheckpointFencedError } from '@zukhruf/checkpoint';
import { waitFor } from '@zukhruf/testing/async';
import { Postgres } from '@zukhruf/testing/postgres';
import postgres from 'postgres';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  Pipeline,
  PipelineError,
  Source,
  type SourceMessage,
  Stream,
  TargetOwnedError,
  type Upstream,
} from '@eltjs/elt';

import { PostgresDestination, PostgresSyncHistory } from './index.ts';
import { warehouseDatabases } from './testing/warehouse-databases.ts';

const databases = warehouseDatabases(
  new Postgres({ environment: process.env }),
);

// Notes keyed by id, read incrementally.
const notes = new Stream({
  name: 'notes',
  jsonSchema: {
    type: 'object',
    description: 'A note.',
    properties: { id: { type: 'string', description: 'Note id.' } },
    required: ['id'],
  },
  primaryKey: ['id'],
  supportedSyncModes: ['incremental'],
  sourceDefinedCursor: true,
});

// Reads its ids in order, each note followed by a STATE that counts the
// notes read, and resumes after the count its state holds. With reset, a
// read starts over with a RESET of the stream; with hold, it waits after the
// note of that id, before its STATE, until its wait resolves; with fail, it throws at that id.
class Notes extends Source {
  readonly identity = 'notes';
  protected readonly catalog: Catalog;
  readonly resumed: unknown[] = [];
  ids: readonly string[];
  reset = false;
  hold: { readonly at: string; readonly wait: () => Promise<void> } | undefined;
  fail: string | undefined;

  constructor(stream: Stream, ids: readonly string[]) {
    super();
    this.catalog = new Catalog([stream]);
    this.ids = ids;
  }

  override coverage() {
    return { description: 'test', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  // No test watches: each runs the pipeline itself.
  override changeSignals() {
    return [];
  }

  protected override async open() {
    return new AsyncDisposableStack();
  }

  protected override async *extract(
    _configuration: CopyConfiguration,
    state: unknown,
  ): AsyncGenerator<SourceMessage> {
    this.resumed.push(state);
    const from =
      !this.reset &&
      typeof state === 'object' &&
      state !== null &&
      'read' in state &&
      typeof state.read === 'number'
        ? state.read
        : 0;
    if (this.reset) yield { type: 'RESET', stream: 'notes' };
    for (const [index, id] of this.ids.entries()) {
      if (index < from) continue;
      if (id === this.fail) throw new Error(`note ${id} is unreadable`);
      yield { stream: 'notes', data: { id } };
      if (id === this.hold?.at) await this.hold.wait();
      yield { type: 'STATE', stream: 'notes', state: { read: index + 1 } };
    }
  }
}

// A database of its own, its URL, a client of it, and the pipeline of a connection id
// with one incremental copy id of the notes into it, which keeps the copy's
// checkpoint in _warehouse.
async function notesDatabase() {
  await using owned = new AsyncDisposableStack();
  const database = owned.use(await databases.database());
  const url = database.connectionString;
  const sql = owned.use(postgres(url, { max: 1, onnotice: () => {} }));
  const destination = new PostgresDestination({ url });
  const pipeline = (id: string, source: Source) =>
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url }),
      connections: [
        new Connection({
          name: id,
          source,
          destination,
          steps: [
            new Copy(notes, destination.table('notes'), {
              id,
              syncMode: 'incremental',
              destinationSyncMode: 'append',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    });
  const loaded = async () =>
    (await sql`SELECT id FROM marts.notes ORDER BY id`).map(({ id }) =>
      String(id),
    );
  // The position that the copy's checkpoint committed, as JSON.
  const position = async (): Promise<unknown> => {
    const [row] =
      await sql`SELECT position FROM _warehouse.zukhruf_checkpoints WHERE position IS NOT NULL`;
    return row === undefined ? undefined : JSON.parse(String(row.position));
  };
  const disposal = owned.move();
  return {
    url,
    sql,
    pipeline,
    loaded,
    position,
    [Symbol.asyncDispose]: () => disposal.disposeAsync(),
  };
}

// A run of source waits after its note at, once its copy prepared the table
// and before it commits, until released.
function holding(source: Notes, at: string) {
  const held = new Latch();
  const release = new Latch();
  source.hold = {
    at,
    wait: async () => {
      held.open();
      await release.wait();
    },
  };
  return { held: held.wait(), release: () => release.open() };
}

// What a run that rejects rejects with.
const rejection = (running: Promise<unknown>) =>
  running.then(
    () => assert.fail('the run succeeded'),
    (error: unknown) => error,
  );

test('a run that a newer run of its copy claimed commits nothing more: its next commit is fenced, it ends cancelled with CheckpointFencedError, and the newer run keeps its rows and its checkpoint', async () => {
  await using database = await notesDatabase();
  const { pipeline, loaded, position } = database;
  const older = new Notes(notes, ['a', 'b']);
  const olderHeld = holding(older, 'b');
  const olderRun = rejection(pipeline('notes', older).run());
  await olderHeld.held;

  const newer = new Notes(notes, ['a', 'b', 'c']);
  await pipeline('notes', newer).run();
  olderHeld.release();
  const error = await olderRun;

  assert.ok(error instanceof PipelineError, String(error));
  const [outcome] = error.results;
  assert.equal(outcome?.cancelled, true);
  assert.ok(
    outcome.failures[0]?.error instanceof CheckpointFencedError,
    String(outcome.failures[0]?.error),
  );
  assert.deepEqual(newer.resumed, [{ read: 1 }]);
  // The older run's b never landed beside the newer run's.
  assert.deepEqual(await loaded(), ['a', 'b', 'c']);
  assert.deepEqual(Reflect.get(Object(await position()), 'state'), {
    read: 3,
  });
});

test('two connections whose copies load one table at once both prepare it, and only the first to commit writes it: the other fails its copy with TargetOwnedError at its commit, leaves no row and no checkpoint, and reads from the start once the table is free', async () => {
  await using database = await notesDatabase();
  const { pipeline, loaded } = database;
  const first = new Notes(notes, ['a']);
  const second = new Notes(notes, ['b']);
  const firstHeld = holding(first, 'a');
  const secondHeld = holding(second, 'b');
  const firstRun = pipeline('first', first).run();
  // What the second run ends with: its error, or that it committed.
  const secondRun = pipeline('second', second)
    .run()
    .then(
      () => 'committed',
      (error: unknown) => error,
    );
  await Promise.all([firstHeld.held, secondHeld.held]);
  firstHeld.release();
  await firstRun;
  secondHeld.release();
  const error = await secondRun;
  const raced = await loaded();
  await pipeline('first', first).clear();
  second.hold = undefined;
  await pipeline('second', second).run();

  assert.deepEqual(
    {
      refused:
        error instanceof PipelineError &&
        error.results.flatMap(({ failures }) =>
          failures.map(({ error }) => error instanceof TargetOwnedError),
        ),
      raced,
      resumed: second.resumed,
      loaded: await loaded(),
    },
    { refused: [true], raced: ['a'], resumed: [null, null], loaded: ['b'] },
  );
  assert.ok(error instanceof PipelineError, String(error));
  assert.match(
    String(error.errors[0]),
    /Target notes is written by \{"copy":"first"\}; \{"copy":"second"\} cannot write it/,
  );
});

test('a clear that fails after it emptied the table, at its commit, keeps the rows and the checkpoint, so the next run of an append copy adds nothing', async () => {
  await using database = await notesDatabase();
  const { sql, pipeline, loaded, position } = database;
  const source = new Notes(notes, ['a', 'b']);
  await pipeline('notes', source).run();
  const saved = await position();
  await sql`
    CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql
    AS $$BEGIN RAISE EXCEPTION 'disk full'; END$$`;
  // A deferred trigger runs at the COMMIT of the transaction that deleted.
  await sql`
    CREATE CONSTRAINT TRIGGER refuse AFTER DELETE ON _warehouse.raw_notes
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse()`;

  await assert.rejects(pipeline('notes', source).clear(), /disk full/);
  const kept = { loaded: await loaded(), position: await position() };
  await sql`DROP TRIGGER refuse ON _warehouse.raw_notes`;
  await pipeline('notes', source).run();

  assert.deepEqual(kept, { loaded: ['a', 'b'], position: saved });
  assert.deepEqual(source.resumed, [null, { read: 2 }]);
  assert.deepEqual(await loaded(), ['a', 'b']);
});

test('a run after a clear loads each row of an append copy once, from no checkpoint', async () => {
  await using database = await notesDatabase();
  const { pipeline, loaded, position } = database;
  const source = new Notes(notes, ['a', 'b']);
  await pipeline('notes', source).run();

  await pipeline('notes', source).clear();
  const cleared = { loaded: await loaded(), position: await position() };
  await pipeline('notes', source).run();

  assert.deepEqual(cleared, { loaded: [], position: undefined });
  assert.deepEqual(source.resumed, [null, null]);
  assert.deepEqual(await loaded(), ['a', 'b']);
});

test('a clear that is refused, as another copy owns the target, keeps the checkpoint of the copy', async () => {
  await using database = await notesDatabase();
  const { sql, pipeline, loaded } = database;
  const checkpoints = async () => [
    ...(await sql<{ consumer_group: string; position: string }[]>`
      SELECT consumer_group, position FROM _warehouse.zukhruf_checkpoints
      WHERE position IS NOT NULL ORDER BY consumer_group`),
  ];
  await pipeline('first', new Notes(notes, ['a'])).run();
  // A dropped table releases its owner, so another copy can take it.
  await sql`DROP TABLE _warehouse.raw_notes CASCADE`;
  await pipeline('second', new Notes(notes, ['b'])).run();
  const saved = await checkpoints();

  await assert.rejects(
    pipeline('first', new Notes(notes, ['a'])).clear(),
    TargetOwnedError,
  );

  assert.deepEqual(
    saved.map(({ consumer_group }) => consumer_group),
    ['first', 'second'],
  );
  assert.deepEqual(await checkpoints(), saved);
  assert.deepEqual(await loaded(), ['b']);
});

test('a clear while a run of the copy is live fences that run, which ends cancelled: nothing it commits lands in the emptied target, and the next run reads from no checkpoint', async () => {
  await using database = await notesDatabase();
  const { pipeline, loaded, position } = database;
  const live = new Notes(notes, ['a', 'b']);
  const liveHeld = holding(live, 'b');
  const running = rejection(pipeline('notes', live).run());
  await liveHeld.held;

  await pipeline('notes', new Notes(notes, [])).clear();
  liveHeld.release();
  const error = await running;
  const cleared = { loaded: await loaded(), position: await position() };
  const next = new Notes(notes, ['a', 'b']);
  await pipeline('notes', next).run();

  assert.ok(error instanceof PipelineError, String(error));
  assert.equal(error.results[0]?.cancelled, true);
  assert.ok(
    error.results[0].failures[0]?.error instanceof CheckpointFencedError,
    String(error.results[0].failures[0]?.error),
  );
  assert.deepEqual(cleared, { loaded: [], position: undefined });
  assert.deepEqual(next.resumed, [null]);
  assert.deepEqual(await loaded(), ['a', 'b']);
});

test('a checkpoint state that holds U+0000, which JSONB would refuse, resumes as it was committed', async () => {
  await using database = await notesDatabase();
  const state = { read: 1, text: 'a\u0000b', 'key\u0000': 'c' };
  // Commits state after its one note, and on resume reads nothing more.
  class Nul extends Notes {
    protected override async *extract(
      _configuration: CopyConfiguration,
      resumed: unknown,
    ): AsyncGenerator<SourceMessage> {
      this.resumed.push(resumed);
      if (resumed !== null) return;
      yield { stream: 'notes', data: { id: 'a' } };
      yield { type: 'STATE', stream: 'notes', state };
    }
  }
  const source = new Nul(notes, []);
  await database.pipeline('notes', source).run();

  await database.pipeline('notes', source).run();

  assert.deepEqual(source.resumed, [null, state]);
  assert.deepEqual(
    Reflect.get(Object(await database.position()), 'state'),
    state,
  );
});

test('a commit whose claim of the target fails on the server fails its copy with the claim error, not with the 25P02 of the rows the commit stages after the claim', async () => {
  await using database = await notesDatabase();
  const source = new Notes(notes, ['a']);
  const held = holding(source, 'a');
  const running = rejection(database.pipeline('notes', source).run());
  await held.held;
  // Prepare found no target. A table of another shape takes its name before
  // the commit, so the claim, which describes the target's columns, fails.
  await database.sql`CREATE TABLE _warehouse.raw_notes ("other" text)`;
  held.release();
  const error = await running;

  assert.ok(error instanceof PipelineError, String(error));
  const failure = error.results[0]?.failures[0]?.error;
  assert.ok(failure instanceof postgres.PostgresError, String(failure));
  assert.deepEqual(
    { code: failure.code, message: failure.message },
    {
      code: '42703',
      message: 'column "id" of relation "_warehouse.raw_notes" does not exist',
    },
  );
});

test('a run stopped while its commit waits for a lock on the table settles while the lock is still held: it rejects with the reason, the sync history records the attempt as cancelled, and the note and the checkpoint of the commit roll back', async (t) => {
  await using database = await notesDatabase();
  const { url, pipeline, loaded, position } = database;
  await pipeline('notes', new Notes(notes, ['a'])).run();
  const source = new Notes(notes, ['a', 'b']);
  const held = holding(source, 'b');
  const controller = new AbortController();
  const reason = new Error('the Mac is about to sleep');
  const running = rejection(
    pipeline('notes', source).run({ signal: controller.signal }),
  );
  await held.held;
  // Another session holds the table, so the commit of b waits for it.
  await using client = postgres(url, { max: 1, onnotice: () => {} });
  await using locker = await client.reserve();
  await locker`BEGIN`;
  await locker`LOCK TABLE _warehouse.raw_notes IN ACCESS EXCLUSIVE MODE`;
  let settled: unknown;
  try {
    held.release();
    await waitFor(
      async () => {
        const [row] = await database.sql<{ waiting: number }[]>`
          SELECT count(*)::int AS waiting FROM pg_stat_activity
          WHERE datname = current_database() AND application_name = 'elt'
            AND wait_event_type = 'Lock'`;
        assert.equal(row?.waiting, 1);
      },
      { signal: t.signal },
    );

    controller.abort(reason);
    // Only a stop of the commit's statement settles the run before the
    // lock goes; else the test's limit ends the wait.
    settled = await untilAborted(running, t.signal);
  } finally {
    await locker`ROLLBACK`;
    await running;
  }

  assert.equal(settled, reason);
  const [attempt] = await database.sql<{ status: string }[]>`
    SELECT status FROM _warehouse.sync_attempts ORDER BY id DESC LIMIT 1`;
  assert.equal(attempt?.status, 'cancelled');
  assert.deepEqual(await loaded(), ['a']);
  assert.deepEqual(Reflect.get(Object(await position()), 'state'), {
    read: 1,
  });
});

test('a run stopped while its copy claims its checkpoint rejects with the reason, and the sync history records the attempt as cancelled, not failed', async (t) => {
  await using database = await notesDatabase();
  const { url, pipeline, loaded } = database;
  await pipeline('notes', new Notes(notes, ['a'])).run();
  const controller = new AbortController();
  const reason = new Error('the Mac is about to sleep');
  // Another session holds the checkpoints, so the claim of the next run
  // waits for them.
  await using client = postgres(url, { max: 1, onnotice: () => {} });
  await using locker = await client.reserve();
  await locker`BEGIN`;
  await locker`LOCK TABLE _warehouse.zukhruf_checkpoints IN ACCESS EXCLUSIVE MODE`;
  const running = rejection(
    pipeline('notes', new Notes(notes, ['a', 'b'])).run({
      signal: controller.signal,
    }),
  );
  let settled: unknown;
  try {
    await waitFor(
      async () => {
        const [row] = await database.sql<{ waiting: number }[]>`
          SELECT count(*)::int AS waiting FROM pg_stat_activity
          WHERE datname = current_database() AND application_name = 'elt'
            AND wait_event_type = 'Lock'`;
        assert.equal(row?.waiting, 1);
      },
      { signal: t.signal },
    );

    controller.abort(reason);
    settled = await untilAborted(running, t.signal);
  } finally {
    await locker`ROLLBACK`;
    await running;
  }

  const recorded = await database.sql<
    { status: string; error: string | null }[]
  >`SELECT status, error FROM _warehouse.sync_attempts ORDER BY id`;
  assert.deepEqual(
    recorded.map(({ status }) => status),
    ['succeeded', 'cancelled'],
    `the attempts recorded: ${JSON.stringify(recorded)}`,
  );
  assert.equal(settled, reason);
  assert.deepEqual(await loaded(), ['a']);
});
