import assert from 'node:assert/strict';
import { randomInt } from 'node:crypto';
import { join } from 'node:path';
import { test } from 'node:test';

import { SemaphoreSlim } from '@zukhruf/async';
import type { Format, Json } from '@zukhruf/checkpoint';
import { TemporaryFiles } from '@zukhruf/fs';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type CopyConfiguration,
  type Partition,
  type PartitionStates,
  Pipeline,
  PipelineError,
  Source,
  type SourceMessage,
  type StateMessage,
  Stream,
  type Upstream,
} from '@eltjs/elt';

import { SQLiteDestination, SQLiteSyncHistory } from './index.ts';
import { storedRows } from './testing/stored-rows.ts';
import { withWarehouse } from './testing/warehouse.ts';

// Pages by URL, read incrementally; with body, a later shape of the same
// stream. With partitioned, each site is a partition.
const pages = ({ name = 'pages', body = false, partitioned = false } = {}) =>
  new Stream({
    name,
    jsonSchema: {
      type: 'object',
      description: 'A page.',
      properties: {
        site: { type: 'string', description: 'Site of the page.' },
        url: { type: 'string', description: 'URL of the page.' },
        ...(body
          ? { body: { type: 'string', description: 'Text of the page.' } }
          : {}),
      },
      required: ['site', 'url'],
    },
    primaryKey: ['site', 'url'],
    ...(partitioned ? { partitionKey: ['site'] } : {}),
    supportedSyncModes: ['incremental'],
    sourceDefinedCursor: true,
    emitsDeletes: true,
  });

// The values of a map state as JSON, as a source keeps them.
const json: Format<Json> = {
  version: 1,
  encode: (value) => value,
  decode: (_version, value) => value,
};

// What a STATE commits of the map states it changed: for each state name,
// the keys it sets and the keys it deletes.
type Changes = Readonly<
  Record<
    string,
    {
      readonly put?: Iterable<readonly [string, Json]>;
      readonly remove?: Iterable<string>;
    }
  >
>;

// A STATE of stream, after the extract makes changes to its map states.
class Commit {
  readonly changes: Changes;
  readonly message: StateMessage;

  constructor(changes: Changes, message: StateMessage) {
    this.changes = changes;
    this.message = message;
  }
}

// One step of a scripted extract: a message to emit, a commit, an error to
// throw, or work on the extract's map states.
type Step =
  SourceMessage | Commit | Error | ((states: PartitionStates) => Promise<void>);

// Emits what the test scripts for each partition by its site, or for each
// stream by its name when the stream is not partitioned, and keeps the state
// and the values of the map states that each extract found when it started.
// A RESET clears the extract's map states first, as a source that resets
// forgets what it kept of the rows it reloads.
class Keyed extends Source {
  readonly identity = 'keyed';
  readonly streams: readonly Stream[];
  protected readonly catalog: Catalog;
  script: Record<string, readonly Step[]> = {};
  sites = ['a', 'b'];
  spaces = ['crawl', 'diff'];
  found: Record<string, Record<string, Record<string, unknown>>> = {};
  states: Record<string, unknown> = {};

  constructor(...streams: Stream[]) {
    super();
    this.streams = streams;
    this.catalog = new Catalog(streams);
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

  protected override partitions() {
    return this.sites.map((site) => ({ site }));
  }

  protected override async *extract(
    configuration: CopyConfiguration,
    state: unknown,
    partition: Partition | null,
    _context: AsyncDisposable,
    _signal: AbortSignal | undefined,
    states: PartitionStates,
  ) {
    const name = String(partition?.site ?? configuration.stream.name);
    this.states[name] = state;
    this.found[name] = await valuesOf(states, this.spaces);
    for (const step of this.script[name] ?? []) {
      if (Error.isError(step)) throw step;
      if (typeof step === 'function') await step(states);
      else if (step instanceof Commit) {
        for (const [space, { put = [], remove = [] }] of Object.entries(
          step.changes,
        )) {
          const values = states.state(space, json);
          for (const [key, value] of put) values.set(key, value);
          for (const key of remove) values.delete(key);
        }
        yield step.message;
      } else {
        if ('type' in step && step.type === 'RESET')
          for (const space of this.spaces) states.state(space, json).clear();
        yield step;
      }
    }
  }
}

// The values of each map state of spaces, by key.
async function valuesOf(
  states: PartitionStates,
  spaces: readonly string[],
): Promise<Record<string, Record<string, unknown>>> {
  return Object.fromEntries(
    await Promise.all(
      spaces.map(async (space): Promise<[string, Record<string, unknown>]> => [
        space,
        Object.fromEntries(
          await Array.fromAsync(states.state(space, json).entries()),
        ),
      ]),
    ),
  );
}

// A file, and a run of an incremental copy of each stream of source, whose
// id is the stream's name; the file keeps the copies' checkpoints.
function pagesFile(directory: string) {
  const destination = withWarehouse(
    new SQLiteDestination({
      path: join(directory, 'data.sqlite'),
    }),
  );
  const pipeline = (source: Keyed) => {
    const steps = source.streams.map(
      (stream) =>
        new Copy(stream, destination.table(stream.name), {
          id: stream.name,
          syncMode: 'incremental',
          destinationSyncMode: 'append_dedup',
        }),
    );
    return {
      steps,
      pipeline: new Pipeline({
        clock: globalThis,
        history: new SQLiteSyncHistory(),
        connections: [
          new Connection({ name: 'pages', source, destination, steps }),
        ],
        admission: new SemaphoreSlim(1),
      }),
    };
  };
  const run = (source: Keyed) => pipeline(source).pipeline.run();
  // Forgets the checkpoint of the copy of stream, keeping its rows.
  const forget = async (source: Keyed, stream: string) => {
    const { steps, pipeline: resetting } = pipeline(source);
    await resetting.reset(steps.filter((copy) => copy.from.name === stream));
  };
  const loaded = () =>
    storedRows(
      destination.path,
      'SELECT site, url FROM pages ORDER BY url',
    ).map(({ site, url }) => `${String(site)}${String(url)}`);
  return { run, forget, loaded };
}

const page = (url: string, site = 'a') => ({
  stream: 'pages',
  data: { site, url },
});
const state = (changes: Changes = {}, stream = 'pages'): Commit =>
  new Commit(changes, { type: 'STATE', stream, state: {} });
const reset = { type: 'RESET' as const, stream: 'pages' };

test('a run that fails after a STATE resumes from the map state values that STATE saved, beside the records it committed', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run, loaded } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = {
    pages: [
      page('1'),
      state({ crawl: { put: [['1', { due: 1 }]] } }),
      page('2'),
      new Error('gone'),
    ],
  };
  await assert.rejects(run(source), PipelineError);
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(
    { found: source.found.pages, loaded: loaded() },
    { found: { crawl: { '1': { due: 1 } }, diff: {} }, loaded: ['a1'] },
  );
});

test('a resumed run reads exactly the map state values that its STATEs put and did not remove since', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = {
    pages: [
      state({
        crawl: {
          put: [
            ['a', 1],
            ['b', 1],
            ['c', 1],
          ],
        },
      }),
      state({ crawl: { put: new Map([['a', 2]]), remove: ['b'] } }),
      state({ crawl: { put: [['d', [1, 'x']]], remove: ['missing'] } }),
    ],
  };
  await run(source);
  const first = source.found.pages;
  source.script = { pages: [state({ crawl: { remove: ['c'] } })] };
  await run(source);
  const second = source.found.pages;
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(
    { first, second, third: source.found.pages },
    {
      first: { crawl: {}, diff: {} },
      second: { crawl: { a: 2, c: 1, d: [1, 'x'] }, diff: {} },
      third: { crawl: { a: 2, d: [1, 'x'] }, diff: {} },
    },
  );
});

test('within one STATE the last put of a key wins', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = {
    pages: [
      state({
        crawl: {
          put: [
            ['k', 1],
            ['k', 2],
          ],
        },
      }),
    ],
  };
  await run(source);
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(source.found.pages, { crawl: { k: 2 }, diff: {} });
});

test('the values of two map states do not meet: a key put or removed in one keeps its value in the other', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = {
    pages: [
      state({ crawl: { put: [['x', 'crawled']] }, diff: { put: [['x', 7]] } }),
      state({ diff: { remove: ['x'] } }),
      state({ crawl: { put: [['y', 'crawled']] } }),
    ],
  };
  await run(source);
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(source.found.pages, {
    crawl: { x: 'crawled', y: 'crawled' },
    diff: {},
  });
});

test('a STATE that changes no map state keeps the values committed before it', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = {
    pages: [state({ crawl: { put: [['x', 1]] } }), state()],
  };
  await run(source);
  source.script = { pages: [state(), state({})] };
  await run(source);
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(source.found.pages, { crawl: { x: 1 }, diff: {} });
});

test('two incremental copies of one connection keep their map state values apart, and a reset of one leaves the map state values of the other', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run, forget } = pagesFile(scratch.path);
  const source = new Keyed(pages(), pages({ name: 'posts' }));
  source.script = {
    pages: [state({ crawl: { put: [['k', 'page']] } })],
    posts: [state({ crawl: { put: [['k', 'post']] } }, 'posts')],
  };
  await run(source);
  source.script = {};
  await run(source);
  const apart = { ...source.found };
  await forget(source, 'pages');

  await run(source);

  assert.deepEqual(
    { apart, afterReset: source.found },
    {
      apart: {
        pages: { crawl: { k: 'page' }, diff: {} },
        posts: { crawl: { k: 'post' }, diff: {} },
      },
      afterReset: {
        pages: { crawl: {}, diff: {} },
        posts: { crawl: { k: 'post' }, diff: {} },
      },
    },
  );
});

test('a source that clears its map states at a whole-stream RESET keeps only what its next STATE sets', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run, loaded } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = {
    pages: [
      page('1'),
      state({ crawl: { put: [['1', 1]] }, diff: { put: [['1', 1]] } }),
    ],
  };
  await run(source);
  source.script = {
    pages: [reset, page('2'), state({ crawl: { put: [['2', 1]] } })],
  };
  await run(source);
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(
    { found: source.found.pages, loaded: loaded() },
    { found: { crawl: { '2': 1 }, diff: {} }, loaded: ['a2'] },
  );
});

test('a reload that resumes reads the map state values that its STATE after the RESET saved', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = {
    pages: [page('1'), state({ crawl: { put: [['1', 1]] } })],
  };
  await run(source);
  source.script = {
    pages: [
      reset,
      page('2'),
      state({ crawl: { put: [['2', 1]] } }),
      new Error('gone'),
    ],
  };
  await assert.rejects(run(source), PipelineError);
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(source.found.pages, { crawl: { '2': 1 }, diff: {} });
});

test('a reset checkpoint starts the next run with no map state values', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run, forget } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = {
    pages: [state({ crawl: { put: [['x', 1]] }, diff: { put: [['y', 1]] } })],
  };
  await run(source);
  await forget(source, 'pages');
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(source.found.pages, { crawl: {}, diff: {} });
});

test('a reload that starts over reads no map state values, and its first STATE replaces the saved ones', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run, loaded } = pagesFile(scratch.path);
  const before = new Keyed(pages());
  before.script = {
    pages: [page('1'), state({ crawl: { put: [['1', 1]] } })],
  };
  await run(before);
  before.script = {
    pages: [
      reset,
      page('2'),
      state({ crawl: { put: [['2', 1]] } }),
      new Error('gone'),
    ],
  };
  await assert.rejects(run(before), PipelineError);
  // The reload's hidden target no longer fits the stream, so the reload
  // starts over.
  const reshaped = new Keyed(pages({ body: true }));
  reshaped.script = {
    pages: [page('3'), state({ crawl: { put: [['3', 1]] } })],
  };
  await run(reshaped);
  const reloaded = reshaped.found.pages;
  reshaped.script = { pages: [] };

  await run(reshaped);

  assert.deepEqual(
    { reloaded, resumed: reshaped.found.pages, loaded: loaded() },
    {
      reloaded: { crawl: {}, diff: {} },
      resumed: { crawl: { '3': 1 }, diff: {} },
      loaded: ['a3'],
    },
  );
});

test('a reload that starts over and ends with no STATE leaves no map state values', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const before = new Keyed(pages());
  before.script = {
    pages: [page('1'), state({ crawl: { put: [['1', 1]] } })],
  };
  await run(before);
  before.script = {
    pages: [
      reset,
      page('2'),
      state({ crawl: { put: [['2', 1]] } }),
      new Error('gone'),
    ],
  };
  await assert.rejects(run(before), PipelineError);
  const reshaped = new Keyed(pages({ body: true }));
  reshaped.script = { pages: [page('3')] };
  await run(reshaped);
  reshaped.script = { pages: [] };

  await run(reshaped);

  assert.deepEqual(reshaped.found.pages, { crawl: {}, diff: {} });
});

test('the same key in two partitions keeps two map state values', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages({ partitioned: true }));
  source.script = {
    a: [page('1', 'a'), state({ crawl: { put: [['k', 'a']] } })],
    b: [page('1', 'b'), state({ crawl: { put: [['k', 'b']] } })],
  };
  await run(source);
  source.script = {};

  await run(source);

  assert.deepEqual(source.found, {
    a: { crawl: { k: 'a' }, diff: {} },
    b: { crawl: { k: 'b' }, diff: {} },
  });
});

test('a partition that the stream no longer lists has its checkpoint and its map state values removed, and the other partition keeps its own', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const path = join(scratch.path, 'data.sqlite');
  const source = new Keyed(pages({ partitioned: true }));
  source.script = {
    a: [state({ crawl: { put: [['k', 'a']] } })],
    b: [state({ crawl: { put: [['k', 'b']] }, diff: { put: [['k', 'b']] } })],
  };
  await run(source);
  source.sites = ['a'];
  source.script = { a: [state()] };
  await run(source);
  // A reset keeps the row of the partition and raises its epoch, which fences
  // a live owner; its checkpoint and its position are gone.
  const checkpoints = storedRows(
    path,
    'SELECT partition, checkpoint_id IS NULL AS reset, position IS NULL AS cleared FROM zukhruf_checkpoints ORDER BY checkpoint_id IS NULL',
  );
  const values = storedRows(
    path,
    'SELECT partition, state, value FROM zukhruf_checkpoint_states',
  );
  source.sites = ['a', 'b'];
  source.script = {};

  await run(source);

  const [kept, dropped] = checkpoints;
  assert.notEqual(kept?.partition, dropped?.partition);
  assert.deepEqual(
    {
      found: source.found,
      states: source.states,
      values,
      checkpoints: checkpoints.map(({ reset, cleared }) => ({
        reset,
        cleared,
      })),
    },
    {
      found: {
        a: { crawl: { k: 'a' }, diff: {} },
        b: { crawl: {}, diff: {} },
      },
      states: { a: {}, b: null },
      values: [{ partition: kept?.partition, state: 'crawl', value: '"a"' }],
      checkpoints: [
        { reset: 0, cleared: 0 },
        { reset: 1, cleared: 1 },
      ],
    },
  );
});

test('a source that clears its map states at a RESET of a partition clears only the map states of that partition', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages({ partitioned: true }));
  source.script = {
    a: [state({ crawl: { put: [['x', 'a']] }, diff: { put: [['x', 'a']] } })],
    b: [state({ crawl: { put: [['x', 'b']] } })],
  };
  await run(source);
  source.script = {
    a: [reset, state({ crawl: { put: [['y', 'a']] } })],
  };
  await run(source);
  source.script = {};

  await run(source);

  assert.deepEqual(source.found, {
    a: { crawl: { y: 'a' }, diff: {} },
    b: { crawl: { x: 'b' }, diff: {} },
  });
});

test('a partition that resets and then fails before its STATE keeps its map state values and its state while another partition saves', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages({ partitioned: true }));
  source.script = {
    a: [
      new Commit(
        { crawl: { put: [['x', 'a']] } },
        { type: 'STATE', stream: 'pages', state: { at: 1 } },
      ),
    ],
    b: [state({ crawl: { put: [['x', 'b']] } })],
  };
  await run(source);
  source.script = {
    a: [reset, new Error('gone')],
    b: [state({ crawl: { put: [['y', 'b']] } })],
  };
  await assert.rejects(run(source), PipelineError);
  source.script = {};

  await run(source);

  assert.deepEqual(
    { found: source.found, a: source.states.a },
    {
      found: {
        a: { crawl: { x: 'a' }, diff: {} },
        b: { crawl: { x: 'b', y: 'b' }, diff: {} },
      },
      a: { at: 1 },
    },
  );
});

test('a second STATE after a RESET of a partition keeps the puts of the first', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages({ partitioned: true }));
  source.script = {
    a: [state({ crawl: { put: [['old', 'a']] } })],
    b: [state({ crawl: { put: [['old', 'b']] } })],
  };
  await run(source);
  source.script = {
    a: [
      reset,
      state({ crawl: { put: [['x', 'a']] } }),
      state({ crawl: { put: [['y', 'a']] } }),
    ],
    b: [state({ crawl: { put: [['y', 'b']] } })],
  };
  await run(source);
  source.script = {};

  await run(source);

  assert.deepEqual(source.found, {
    a: { crawl: { x: 'a', y: 'a' }, diff: {} },
    b: { crawl: { old: 'b', y: 'b' }, diff: {} },
  });
});

test('a second STATE after a whole-stream RESET keeps the puts of the first', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = { pages: [state({ crawl: { put: [['old', 1]] } })] };
  await run(source);
  source.script = {
    pages: [
      reset,
      state({ crawl: { put: [['x', 1]] } }),
      state({ crawl: { put: [['y', 1]] } }),
    ],
  };
  await run(source);
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(source.found.pages, { crawl: { x: 1, y: 1 }, diff: {} });
});

test('a map state that no STATE saved reads as an empty map, in a checkpoint never saved and in one saved with another map state', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  const read: unknown[] = [];
  const never = async (states: PartitionStates) => {
    read.push(await valuesOf(states, ['never']));
  };
  source.script = { pages: [never, state({ crawl: { put: [['x', 1]] } })] };
  await run(source);
  source.script = { pages: [never] };

  await run(source);

  assert.deepEqual(read, [{ never: {} }, { never: {} }]);
});

test('an extract that reads a map state after its STATE reads the map state values that STATE saved', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = { pages: [state({ crawl: { put: [['x', 1]] } })] };
  await run(source);
  let read: unknown;
  source.script = {
    pages: [
      state({ crawl: { put: [['y', 2]], remove: ['x'] } }),
      async (states) => {
        read = (await valuesOf(states, ['crawl'])).crawl;
      },
    ],
  };

  await run(source);

  assert.deepEqual(read, { y: 2 });
});

test('an extract that changes a value it read from a map state reads the committed value when it reads it again', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = { pages: [state({ crawl: { put: [['x', { due: [1] }]] } })] };
  await run(source);
  let again: unknown;
  source.script = {
    pages: [
      async (states) => {
        const crawl = states.state('crawl', json);
        const x = await crawl.get('x');
        assert.ok(x instanceof Object);
        assert.ok('due' in x);
        assert.ok(Array.isArray(x.due));
        x.due.push(2);
        again = await crawl.get('x');
      },
    ],
  };

  await run(source);

  assert.deepEqual(again, { due: [1] });
});

test('a source that clears its map states at a RESET and sets a key again keeps its new value', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = {
    pages: [
      state({
        crawl: {
          put: [
            ['x', 'old'],
            ['y', 'old'],
          ],
        },
      }),
    ],
  };
  await run(source);
  source.script = { pages: [reset, state({ crawl: { put: [['x', 'new']] } })] };
  await run(source);
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(source.found.pages, { crawl: { x: 'new' }, diff: {} });
});

// Names that a LIKE pattern, a case-insensitive collation or a comparison
// that ignores trailing spaces would take for one another.
const lookalikes = ['A', 'a', 'a ', '%', '_', '\\', '😀'];

test('partitions, map states and keys whose names differ only in case, in a trailing space or in a LIKE wildcard keep their own map state values when one is reset, cleared or removed', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages({ partitioned: true }));
  source.sites = lookalikes;
  source.spaces = lookalikes;
  const every = (site: string) =>
    Object.fromEntries(
      lookalikes.map((space) => [
        space,
        Object.fromEntries(
          lookalikes.map((key) => [key, `${site}/${space}/${key}`]),
        ),
      ]),
    );
  source.script = Object.fromEntries(
    lookalikes.map((site) => [
      site,
      [
        state(
          Object.fromEntries(
            Object.entries(every(site)).map(([space, keys]) => [
              space,
              { put: Object.entries(keys) },
            ]),
          ),
        ),
      ],
    ]),
  );
  await run(source);
  // _ leaves the listing, a resets, and A removes a key in two spaces.
  source.sites = lookalikes.filter((site) => site !== '_');
  source.script = {
    A: [state({ a: { remove: ['a'] }, _: { remove: ['%'] } })],
    a: [reset, state()],
  };
  await run(source);
  source.sites = lookalikes;
  source.script = {};

  await run(source);

  const none = Object.fromEntries(lookalikes.map((space) => [space, {}]));
  const A = every('A');
  delete A.a?.a;
  delete A._?.['%'];
  assert.deepEqual(source.found, {
    ...Object.fromEntries(lookalikes.map((site) => [site, every(site)])),
    A,
    a: none,
    _: none,
  });
});

test('a map state value is kept exactly: nested objects, null, text beyond ASCII and U+0000 in a string', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  const values = {
    nested: { a: { b: [1, { c: null }, [true, -1.5]] }, d: 'x' },
    null: null,
    text: 'é ü 😀 عربي 中文',
    nul: 'a\u0000b',
  };
  source.script = {
    pages: [state({ crawl: { put: Object.entries(values) } })],
  };
  await run(source);
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(source.found.pages, { crawl: values, diff: {} });
});

// 5000 random characters of the CJK block: about 15 KB of UTF-8 that no
// compression shortens, past the 2704 bytes of a Postgres btree row.
const incompressible = () =>
  Array.from({ length: 5000 }, () =>
    String.fromCodePoint(0x4e00 + randomInt(0x5000)),
  ).join('');

test('a 5000-character key in a 5000-character map state is saved, read and removed', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  const space = incompressible();
  const key = incompressible();
  source.spaces = [space];
  source.script = {
    pages: [
      state({
        [space]: {
          put: [
            [key, 1],
            ['k', 2],
          ],
        },
      }),
    ],
  };
  await run(source);
  source.script = { pages: [state({ [space]: { remove: [key] } })] };
  await run(source);
  const saved = source.found.pages;
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(
    { saved, removed: source.found.pages },
    { saved: { [space]: { [key]: 1, k: 2 } }, removed: { [space]: { k: 2 } } },
  );
});

test('a target dropped by hand makes its copy read from no checkpoint, with none of the map state values committed before', async () => {
  await using scratch = await new TemporaryFiles().directory('elt-entries-');
  const { run } = pagesFile(scratch.path);
  const source = new Keyed(pages());
  source.script = {
    pages: [page('1'), state({ crawl: { put: [['1', 'seen']] } })],
  };
  await run(source);
  {
    using database = open(join(scratch.path, 'data.sqlite'));
    database.exec('DROP TABLE raw_pages');
  }
  source.script = { pages: [] };

  await run(source);

  assert.deepEqual(
    { found: source.found.pages, state: source.states.pages },
    { found: { crawl: {}, diff: {} }, state: null },
  );
});
