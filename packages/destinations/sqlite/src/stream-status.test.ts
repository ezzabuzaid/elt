import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';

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
  type Upstream,
} from '@eltjs/elt';

import {
  SQLiteDestination,
  SQLiteSyncHistory,
  readPassStatus,
} from './index.ts';
import { heldStep } from './testing/held-step.ts';
import { storedRows } from './testing/stored-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

// A step of a read: a message, a wait the test ends, or a failure.
type Step = SourceMessage | (() => Promise<void>);

// Reads the steps a test scripts for each stream, keyed by the stream's name.
class Scripted extends Source {
  readonly identity = 'scripted';
  readonly streams: readonly Stream[];
  protected readonly catalog: Catalog;
  readonly #steps: Readonly<Record<string, readonly Step[]>>;

  constructor(steps: Readonly<Record<string, readonly Step[]>>) {
    super();
    this.streams = Object.keys(steps).map(
      (name) =>
        new Stream({
          name,
          jsonSchema: {
            type: 'object',
            description: 'Records.',
            properties: { id: { type: 'string', description: 'Record id.' } },
          },
          supportedSyncModes: ['full_refresh'],
        }),
    );
    this.catalog = new Catalog(this.streams);
    this.#steps = steps;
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

  protected override async *extract(configuration: CopyConfiguration) {
    for (const step of this.#steps[configuration.stream.name] ?? [])
      if (typeof step === 'function') await step();
      else yield step;
  }
}

const record = (stream: string, id: string) => ({ stream, data: { id } });

// Runs one connection, which copies each stream into a table of its own.
function run(
  destination: SQLiteDestination,
  name: string,
  steps: Readonly<Record<string, readonly Step[]>>,
) {
  const source = new Scripted(steps);
  return new Pipeline({
    clock: globalThis,
    connections: [
      new Connection({
        name,
        source,
        destination,
        steps: source.streams.map(
          (stream) =>
            new Copy(stream, destination.table(`${name}_${stream.name}`)),
        ),
      }),
    ],
    history: new SQLiteSyncHistory(),
    admission: new SemaphoreSlim(1),
  }).run();
}

test('a stream that its connection no longer copies leaves the status, whose current_as_of moves on without it, while the history keeps its attempts, and a run of another connection leaves the streams of the first', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(scratch.path, 'data.sqlite') }),
  );
  const notes = [record('notes', 'n1')];
  const streamsOf = ({ streams }: ReturnType<typeof readPassStatus>) =>
    streams.map(({ connection, stream }) => [connection, stream]);

  await run(destination, 'notes', {
    archive: [record('archive', 'a1')],
    notes,
  });
  const both = readPassStatus(destination.path);
  await run(destination, 'notes', { notes });
  const left = readPassStatus(destination.path);
  await run(destination, 'mail', { inbox: [record('inbox', 'i1')] });
  const other = readPassStatus(destination.path);

  assert.deepEqual(streamsOf(both), [
    ['notes', 'archive'],
    ['notes', 'notes'],
  ]);
  assert.deepEqual(streamsOf(left), [['notes', 'notes']]);
  assert.equal(left.pass?.state, 'succeeded');
  assert.equal(left.pass.currentAsOf, left.pass.startedAt);
  assert.deepEqual(streamsOf(other), [
    ['mail', 'inbox'],
    ['notes', 'notes'],
  ]);
  assert.equal(other.pass?.currentAsOf, left.pass.startedAt);
  assert.deepEqual(
    storedRows(
      destination.path,
      'SELECT stream FROM extraction_coverage ORDER BY attempt_id, stream',
    ),
    [
      { stream: 'archive' },
      { stream: 'notes' },
      { stream: 'notes' },
      { stream: 'inbox' },
    ],
  );
});

test('a stream reads when its newest ended attempt ended, so a first try that runs differs from a try after a failure', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-status-');
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(scratch.path, 'data.sqlite') }),
  );
  const first = heldStep();
  const second = heldStep();
  const broken = async () => {
    throw new Error('The notes broke');
  };

  const failing = assert.rejects(
    run(destination, 'notes', { notes: [first.step, broken] }),
    PipelineError,
  );
  await first.reached;
  const firstTry = readPassStatus(destination.path);
  first.release();
  await failing;
  const failed = readPassStatus(destination.path);
  const passing = run(destination, 'notes', {
    notes: [second.step, record('notes', 'n1')],
  });
  await second.reached;
  const secondTry = readPassStatus(destination.path);
  second.release();
  await passing;
  const loaded = readPassStatus(destination.path);

  const notes = { connection: 'notes', stream: 'notes' };
  const never = { lastSucceededAt: null, currency: null };
  assert.equal(failed.pass?.state, 'failed');
  assert.equal(loaded.pass?.state, 'succeeded');
  assert.deepEqual(
    [firstTry, failed, secondTry, loaded].map(({ streams }) => streams),
    [
      [
        {
          ...notes,
          ...never,
          state: 'running',
          error: null,
          lastCompletedAt: null,
        },
      ],
      [
        {
          ...notes,
          ...never,
          state: 'failed',
          error: 'The notes broke',
          lastCompletedAt: failed.pass.completedAt,
        },
      ],
      [
        {
          ...notes,
          ...never,
          state: 'running',
          error: null,
          lastCompletedAt: failed.pass.completedAt,
        },
      ],
      [
        {
          ...notes,
          state: 'succeeded',
          error: null,
          lastSucceededAt: loaded.pass.completedAt,
          currency: { kind: 'live', asOf: loaded.pass.startedAt },
          lastCompletedAt: loaded.pass.completedAt,
        },
      ],
    ],
  );
});
