import assert from 'node:assert/strict';
import { join } from 'node:path';
import { test } from 'node:test';
import { setImmediate } from 'node:timers/promises';

import { SemaphoreSlim } from '@zukhruf/async';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

import {
  Connection,
  Copy,
  DerivedDatasetError,
  IterableSource,
  type LoadedRow,
  Pipeline,
  UniformRule,
} from '@eltjs/elt';

import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
} from './index.ts';
import { withWarehouse } from './testing/warehouse.ts';

const loud = { loud: { type: 'text', description: 'The id, loud.' } } as const;

// A rule of a model that cannot say which one it is while it is unreachable.
// It keeps each input that it was asked for.
class Shout extends UniformRule<string, typeof loud, readonly ['id']> {
  reachable = true;
  readonly paid: string[] = [];
  override readonly key = { name: 'id', description: 'The note.' };
  override readonly output = loud;
  override readonly batch = 10;
  override readonly concurrency = 1;
  override readonly reads = ['id'] as const;

  override read({ id }: LoadedRow<'id'>) {
    return { key: String(id), input: String(id) };
  }

  override async madeBy() {
    if (!this.reachable) throw new Error('the model is unreachable');
    return 'shout';
  }

  override async compute(inputs: readonly string[]) {
    this.paid.push(...inputs);
    return inputs.map((id) => ({ value: { loud: id.toUpperCase() } }));
  }
}

// Notes loaded into a file of folder, and the computed dataset shouted, which
// rule makes from each note.
function shouting(folder: string, rule: Shout) {
  const upstream = { ids: ['a', 'b'] };
  const source = new IterableSource({
    identity: 'notes',
    streams: {
      notes: {
        description: 'The notes that the test sets.',
        jsonSchema: {
          type: 'object',
          description: 'A note.',
          properties: { id: { type: 'string', description: 'Note id.' } },
          required: ['id'],
        },
        primaryKey: ['id'],
        snapshot: () => upstream.ids.map((id) => ({ id })),
      },
    },
  });
  const destination = withWarehouse(
    new SQLiteDestination({ path: join(folder, 'data.sqlite') }),
  );
  const table = destination.table('notes');
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'notes',
        source,
        destination,
        steps: [new Copy(source.streams.notes, table)],
      }),
    ],
    derived: [
      new ComputedDataset({
        into: destination,
        name: 'shouted',
        description: 'Each note, loud.',
        from: [table],
        compute: rule,
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  return { upstream, pipeline, path: destination.path };
}

const read = (path: string, sql: string) => {
  using database = open(path, { readOnly: true });
  return database
    .prepare(sql)
    .all()
    .map((row) => ({ ...row }));
};

const status = (path: string) =>
  read(path, 'SELECT dataset, state, error FROM derived_status');

const datasetFailure = {
  name: DerivedDatasetError.name,
  message: 'Derived dataset shouted failed: the model is unreachable',
};

test('a computed dataset whose rule cannot say what makes its rows, after a good refresh, fails in derived_status with the error, and is current again once the rule can, with no unchanged row paid again', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-identity-');
  const rule = new Shout();
  const { upstream, pipeline, path } = shouting(scratch.path, rule);
  await pipeline.run();
  upstream.ids = ['a', 'b', 'c'];

  rule.reachable = false;
  await assert.rejects(pipeline.run(), datasetFailure);
  const meanwhile = status(path);
  rule.reachable = true;
  await pipeline.run();

  assert.deepEqual(
    {
      meanwhile,
      after: status(path),
      outputs: read(path, 'SELECT loud FROM shouted ORDER BY loud'),
      paid: rule.paid,
    },
    {
      meanwhile: [
        {
          dataset: 'shouted',
          state: 'failed',
          error: 'the model is unreachable',
        },
      ],
      after: [{ dataset: 'shouted', state: 'current', error: null }],
      outputs: [{ loud: 'A' }, { loud: 'B' }, { loud: 'C' }],
      paid: ['a', 'b', 'c'],
    },
  );
});

test('a computed dataset whose rule cannot say what makes its rows on the first run fails in derived_status with the error', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-identity-');
  const rule = new Shout();
  rule.reachable = false;
  const { pipeline, path } = shouting(scratch.path, rule);

  await assert.rejects(pipeline.run(), datasetFailure);

  assert.deepEqual(status(path), [
    { dataset: 'shouted', state: 'failed', error: 'the model is unreachable' },
  ]);
});

test('a run rejects with the failure of the rule, not of the status, when derived_status cannot record it, and a warning says why it could not', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-identity-');
  const rule = new Shout();
  rule.reachable = false;
  const { pipeline, path } = shouting(scratch.path, rule);
  {
    using database = open(path);
    database.exec(
      `CREATE TRIGGER refuse BEFORE INSERT ON "_elt_derived_status" WHEN NEW."state" = 'failed' BEGIN SELECT RAISE(ABORT, 'the status is refused'); END`,
    );
  }

  const refused = new Set<string | undefined>();
  const warned = (warning: Error & { code?: string; detail?: string }) => {
    if (warning.code === 'ELT_UNRECORDED_REFRESH') refused.add(warning.detail);
  };
  process.on('warning', warned);

  try {
    await assert.rejects(pipeline.run(), datasetFailure);
    // Node emits a warning on the tick after it.
    await setImmediate();
  } finally {
    process.off('warning', warned);
  }

  assert.deepEqual(
    { status: status(path), refused: [...refused] },
    { status: [], refused: ['the status is refused'] },
  );
});
