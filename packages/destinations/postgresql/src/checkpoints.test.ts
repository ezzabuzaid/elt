import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { CheckpointFencedError } from '@zukhruf/checkpoint';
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

  override async currentAsOf() {
    return null;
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

// A database of its own and a pipeline of one incremental copy of the notes
// into it, which keeps the copy's checkpoint in _warehouse.
async function notesDatabase() {
  const database = await databases.database();
  const url = database.connectionString;
  const sql = postgres(url, { max: 1, onnotice: () => {} });
  const destination = new PostgresDestination({ url });
  const pipeline = (source: Notes) =>
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url }),
      connections: [
        new Connection({
          name: 'notes',
          source,
          destination,
          steps: [
            new Copy(notes, destination.table('notes'), {
              id: 'notes',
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
  return {
    pipeline,
    loaded,
    position,
    async [Symbol.asyncDispose]() {
      await sql.end();
      await database[Symbol.asyncDispose]();
    },
  };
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
  const release = Promise.withResolvers<void>();
  const held = Promise.withResolvers<void>();
  const older = new Notes(notes, ['a', 'b']);
  older.hold = {
    at: 'b',
    wait: async () => {
      held.resolve();
      await release.promise;
    },
  };
  const olderRun = rejection(pipeline(older).run());
  await held.promise;

  const newer = new Notes(notes, ['a', 'b', 'c']);
  await pipeline(newer).run();
  release.resolve();
  const error = await olderRun;

  assert.ok(error instanceof PipelineError, String(error));
  const [outcome] = error.results;
  assert.equal(outcome?.cancelled, true);
  assert.ok(
    outcome?.failures[0]?.error instanceof CheckpointFencedError,
    String(outcome?.failures[0]?.error),
  );
  assert.deepEqual(newer.resumed, [{ read: 1 }]);
  // The older run's b never landed beside the newer run's.
  assert.deepEqual(await loaded(), ['a', 'b', 'c']);
  assert.deepEqual(Reflect.get(Object(await position()), 'state'), {
    read: 3,
  });
});

test('two connections whose copies load one table at once both prepare it, and only the first to commit writes it: the other fails its copy with TargetOwnedError at its commit, leaves no row and no checkpoint, and reads from the start once the table is free', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(url, { max: 1, onnotice: () => {} }),
    (sql) => sql.end(),
  );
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
  // A run of source waits after its note at, once its copy prepared the
  // table and before it commits, until released.
  const holding = (source: Notes, at: string) => {
    const held = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    source.hold = {
      at,
      wait: async () => {
        held.resolve();
        await release.promise;
      },
    };
    return { held: held.promise, release: release.resolve };
  };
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
  await database.pipeline(source).run();

  await database.pipeline(source).run();

  assert.deepEqual(source.resumed, [null, state]);
  assert.deepEqual(
    Reflect.get(Object(await database.position()), 'state'),
    state,
  );
});

test('a commit whose claim of the target fails on the server fails its copy with the claim error, not with the 25P02 of the rows the commit stages after the claim', async () => {
  await using database = await databases.database();
  const url = database.connectionString;
  await using clients = new AsyncDisposableStack();
  const sql = clients.adopt(
    postgres(url, { max: 1, onnotice: () => {} }),
    (sql) => sql.end(),
  );
  const destination = new PostgresDestination({ url });
  const source = new Notes(notes, ['a']);
  const held = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  source.hold = {
    at: 'a',
    wait: async () => {
      held.resolve();
      await release.promise;
    },
  };
  const running = rejection(
    new Pipeline({
      clock: globalThis,
      history: new PostgresSyncHistory({ url }),
      connections: [
        new Connection({
          name: 'notes',
          source,
          destination,
          steps: [
            new Copy(notes, destination.table('notes'), {
              id: 'notes',
              syncMode: 'incremental',
              destinationSyncMode: 'append',
            }),
          ],
        }),
      ],
      admission: new SemaphoreSlim(1),
    }).run(),
  );
  await held.promise;
  // Prepare found no target. A table of another shape takes its name before
  // the commit, so the claim, which describes the target's columns, fails.
  await sql`CREATE TABLE _warehouse.raw_notes ("other" text)`;
  release.resolve();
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
