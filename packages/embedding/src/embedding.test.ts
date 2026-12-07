import assert from 'node:assert/strict';
import { join } from 'node:path';

import type {
  EmbeddingModelV4,
  EmbeddingModelV4CallOptions,
  EmbeddingModelV4Result,
} from '@ai-sdk/provider';
import { TemporaryFiles } from '@zukhruf/fs';
import { test } from '@zukhruf/parameterized-test';
import { open } from '@zukhruf/sqlite-open';
import { waitFor } from '@zukhruf/testing/async';
import { Vector } from '@zukhruf/vectors';
import { fromSql } from '@zukhruf/vectors/sqlite';
import { APICallError } from 'ai';

import {
  Connection,
  Copy,
  IterableSource,
  Pipeline,
  type PipelineClock,
} from '@eltjs/elt';
import {
  ComputedDataset,
  SQLiteDestination,
  SQLiteSyncHistory,
  openDestination,
  warehouse,
} from '@eltjs/elt-sqlite';

import { Embedding } from './embedding.ts';

// The destination, with the warehouse declaration applied to its file, as a
// host applies it before the first load.
function withWarehouse(destination: SQLiteDestination): SQLiteDestination {
  using database = openDestination(destination.path);
  warehouse.apply(database, { rows: 'keep' });
  return destination;
}

// A model server cannot run in a test, so this stands in for one: a real
// EmbeddingModelV4 whose vector of a text counts each letter a to z. It
// refuses every call while refusing is set.
class LetterModel implements EmbeddingModelV4 {
  readonly specificationVersion = 'v4';
  readonly provider = 'test';
  readonly modelId: string;
  readonly maxEmbeddingsPerCall = undefined;
  readonly supportsParallelCalls = true;
  readonly embedded: string[] = [];
  // What the model answers for a text, in place of counting its letters.
  readonly answers = new Map<string, number[]>();
  refusing = false;
  // Each call the model got, and the status it answers a call of these values
  // with, as a model server refuses over HTTP.
  readonly calls: (readonly string[])[] = [];
  answer: (values: readonly string[]) => number | null = () => null;
  // A call of these values never answers, until its signal aborts it.
  hangs: (values: readonly string[]) => boolean = () => false;

  constructor(modelId: string) {
    this.modelId = modelId;
  }

  async doEmbed({
    values,
    abortSignal,
  }: EmbeddingModelV4CallOptions): Promise<EmbeddingModelV4Result> {
    if (this.hangs(values))
      await new Promise((_, reject) =>
        abortSignal?.addEventListener('abort', () =>
          reject(abortSignal.reason),
        ),
      );
    if (this.refusing) throw new Error('the model server is down');
    this.calls.push(values);
    const status = this.answer(values);
    if (status !== null)
      throw new APICallError({
        message: `The model answered ${status}`,
        url: 'http://model.test/embeddings',
        requestBodyValues: { input: values },
        statusCode: status,
      });
    this.embedded.push(...values);
    return {
      embeddings: values.map((text) => this.answers.get(text) ?? letters(text)),
      warnings: [],
    };
  }
}

const letters = (text: string) =>
  Array.from(
    { length: 26 },
    (_, index) =>
      [...text.toLowerCase()].filter(
        (letter) => letter.charCodeAt(0) - 97 === index,
      ).length,
  );

type Listing = {
  readonly id: string;
  readonly title: string;
  readonly description: string | null;
};

const listingSchema = {
  type: 'object',
  description: 'A listing.',
  properties: {
    id: { type: 'string', description: 'Listing id.' },
    title: { type: 'string', description: 'Title.' },
    description: { type: ['string', 'null'], description: 'Text.' },
  },
  required: ['id', 'title', 'description'],
} as const;

// The timers of a rule, which a test fires by hand: no real model call waits
// out a limit of minutes in a test.
class HandClock {
  readonly timers = new Map<symbol, { callback: () => void; ms: number }>();

  setTimeout(callback: () => void, ms: number) {
    const timer = Symbol('timer');
    this.timers.set(timer, { callback, ms });
    return timer;
  }

  clearTimeout(timer: unknown) {
    if (typeof timer === 'symbol') this.timers.delete(timer);
  }

  fire() {
    for (const { callback } of this.timers.values()) callback();
  }
}

function listingsImport(
  directory: string,
  model: () => LetterModel,
  clock:
    | Pick<typeof globalThis, 'setTimeout' | 'clearTimeout'>
    | HandClock = globalThis,
  dimensions: () => number = () => 26,
  batch?: number,
) {
  // Listings, loaded into raw_listings and read through listings; they can
  // change between runs.
  const host: { rows: readonly Listing[] } = { rows: [] };
  const source = new IterableSource({
    identity: 'listings',
    streams: {
      listings: {
        description: 'The listings that the test sets.',
        jsonSchema: listingSchema,
        primaryKey: ['id'],
        snapshot: () => host.rows,
      },
    },
  });
  const path = join(directory, 'data.sqlite');
  const destination = withWarehouse(new SQLiteDestination({ path }));
  const target = destination.table('listings');
  const pipeline = () =>
    new Pipeline({
      clock: globalThis,
      history: new SQLiteSyncHistory(),
      connections: [
        new Connection({
          name: 'listings',
          source,
          destination,
          steps: [new Copy(source.streams.listings, target)],
        }),
      ],
      derived: [
        new ComputedDataset({
          into: destination,
          name: 'listing_vectors',
          description: 'The vector of each listing.',
          from: [target],
          compute: new Embedding({
            model: model(),
            dimensions: dimensions(),
            clock,
            key: 'id',
            fields: ['title', 'description'],
            batch,
          }),
        }),
      ],
    });
  const vectors = () => {
    using database = open(path, { readOnly: true });
    return database
      .prepare(
        'SELECT id, status, rule, error, vector FROM listing_vectors ORDER BY id',
      )
      .all()
      .map(({ id, status, rule, error, vector }) => ({
        id,
        status,
        rule,
        error,
        vector:
          vector instanceof Uint8Array
            ? [...fromSql(Vector, vector).values]
            : null,
      }));
  };
  return {
    host,
    run: (options?: { signal: AbortSignal }) => pipeline().run(options),
    vectors,
  };
}

const unit = (values: readonly number[]) => {
  const rounded = Float32Array.from(values);
  const length = Math.sqrt(
    rounded.reduce((sum, value) => sum + value * value, 0),
  );
  return [...Float32Array.from(rounded, (value) => value / length)];
};

test('each listing with text gets the unit vector of its title and description from the model, and a listing with no text gets none', async () => {
  await using scratch = await new TemporaryFiles().directory('embedding-');
  const model = new LetterModel('letters-1');
  const listings = listingsImport(scratch.path, () => model);
  listings.host.rows = [
    { id: '1', title: 'red car', description: 'fast' },
    { id: '2', title: 'blue bike', description: null },
    { id: '3', title: ' ', description: null },
  ];

  await listings.run();

  assert.deepEqual(listings.vectors(), [
    {
      id: '1',
      status: 'computed',
      rule: 'test/letters-1 (26 dimensions)',
      error: null,
      vector: unit(letters('red car\nfast')),
    },
    {
      id: '2',
      status: 'computed',
      rule: 'test/letters-1 (26 dimensions)',
      error: null,
      vector: unit(letters('blue bike')),
    },
  ]);
});

test('the next run embeds only the listings whose text changed, and another model embeds every listing again', async () => {
  await using scratch = await new TemporaryFiles().directory('embedding-');
  let model = new LetterModel('letters-1');
  const listings = listingsImport(scratch.path, () => model);
  listings.host.rows = [
    { id: '1', title: 'red car', description: 'fast' },
    { id: '2', title: 'blue bike', description: null },
  ];
  await listings.run();
  listings.host.rows = [
    { id: '1', title: 'red car', description: 'fast' },
    { id: '2', title: 'green bike', description: null },
  ];

  await listings.run();
  const changed = model.embedded.slice(2);
  model = new LetterModel('letters-2');
  await listings.run();

  assert.deepEqual(changed, ['green bike']);
  assert.deepEqual(model.embedded.toSorted(), ['green bike', 'red car\nfast']);
  assert.deepEqual(
    listings.vectors().map(({ id, rule }) => ({ id, rule })),
    [
      { id: '1', rule: 'test/letters-2 (26 dimensions)' },
      { id: '2', rule: 'test/letters-2 (26 dimensions)' },
    ],
  );
});

test('a model that answers a vector of other dimensions than the rule declares stores that listing failed, naming both counts, and keeps its neighbour', async () => {
  await using scratch = await new TemporaryFiles().directory('embedding-');
  const model = new LetterModel('letters-1');
  const listings = listingsImport(scratch.path, () => model);
  listings.host.rows = [
    { id: '1', title: 'red car', description: null },
    { id: '2', title: 'blue van', description: null },
  ];
  model.answers.set('blue van', [3, 4]);

  await listings.run();

  assert.deepEqual(
    listings.vectors().map(({ id, status, error }) => ({ id, status, error })),
    [
      { id: '1', status: 'computed', error: null },
      {
        id: '2',
        status: 'failed',
        error:
          'The column vector takes a vector of 26 dimensions, and the rule gave one of 2.',
      },
    ],
  );
});

test('another number of dimensions embeds every listing again, as one model can give vectors of several sizes', async () => {
  await using scratch = await new TemporaryFiles().directory('embedding-');
  const model = new LetterModel('letters-1');
  let dimensions = 26;
  const listings = listingsImport(
    scratch.path,
    () => model,
    globalThis,
    () => dimensions,
  );
  listings.host.rows = [
    { id: '1', title: 'red car', description: null },
    { id: '2', title: 'blue van', description: null },
  ];
  await listings.run();
  model.embedded.length = 0;
  dimensions = 2;
  model.answers.set('red car', [3, 4]);
  model.answers.set('blue van', [0, 2]);

  await listings.run();

  assert.deepEqual(model.embedded.toSorted(), ['blue van', 'red car']);
  assert.deepEqual(listings.vectors(), [
    {
      id: '1',
      status: 'computed',
      rule: 'test/letters-1 (2 dimensions)',
      error: null,
      vector: [0.6000000238418579, 0.800000011920929],
    },
    {
      id: '2',
      status: 'computed',
      rule: 'test/letters-1 (2 dimensions)',
      error: null,
      vector: [0, 1],
    },
  ]);
});

test('a model that refuses a call stores those listings failed with why, the run still succeeds, and the next run embeds them', async () => {
  await using scratch = await new TemporaryFiles().directory('embedding-');
  const model = new LetterModel('letters-1');
  const listings = listingsImport(scratch.path, () => model);
  listings.host.rows = [{ id: '1', title: 'red car', description: null }];
  model.refusing = true;

  await listings.run();
  const failed = listings.vectors();
  model.refusing = false;
  await listings.run();

  assert.deepEqual(failed, [
    {
      id: '1',
      status: 'failed',
      rule: 'test/letters-1 (26 dimensions)',
      error: 'the model server is down',
      vector: null,
    },
  ]);
  assert.deepEqual(
    listings.vectors().map(({ id, status }) => ({ id, status })),
    [{ id: '1', status: 'computed' }],
  );
});

test('a model that answers a vector with no usable length stores that listing failed with why, keeps its neighbour, and asks again at the next refresh', async () => {
  await using scratch = await new TemporaryFiles().directory('embedding-');
  const model = new LetterModel('letters-1');
  const listings = listingsImport(scratch.path, () => model);
  listings.host.rows = [
    { id: '1', title: 'red car', description: null },
    // No letter to count, so the model answers an all-zero vector.
    { id: '2', title: '1234', description: null },
    { id: '3', title: 'blue van', description: null },
    { id: '4', title: 'old bus', description: null },
  ];
  model.answers.set('blue van', [Number.NaN, 1]);
  model.answers.set('old bus', [Number.POSITIVE_INFINITY, 1]);

  await listings.run();
  const first = listings.vectors();
  model.answers.clear();
  await listings.run();

  assert.deepEqual(
    first.map(({ id, status, vector }) => ({
      id,
      status,
      stored: vector !== null,
    })),
    [
      { id: '1', status: 'computed', stored: true },
      { id: '2', status: 'failed', stored: false },
      { id: '3', status: 'failed', stored: false },
      { id: '4', status: 'failed', stored: false },
    ],
  );
  for (const { id, error } of first.filter(({ id }) => id !== '1'))
    assert.match(String(error), /length/, `listing ${String(id)}`);
  assert.deepEqual(
    listings.vectors().map(({ id, status }) => ({ id, status })),
    [
      { id: '1', status: 'computed' },
      { id: '2', status: 'failed' },
      { id: '3', status: 'computed' },
      { id: '4', status: 'computed' },
    ],
  );
  assert.equal(
    model.embedded.filter((text) => text === 'red car').length,
    1,
    'a computed listing is not asked again',
  );
  assert.equal(
    model.embedded.filter((text) => text === '1234').length,
    2,
    'a failed listing is asked again',
  );
});

test('an input the model refuses fails only its own row, and the next run asks again only for it', async () => {
  await using scratch = await new TemporaryFiles().directory('embedding-');
  const model = new LetterModel('letters-1');
  const listings = listingsImport(scratch.path, () => model);
  listings.host.rows = [
    'red car',
    'too long',
    'blue van',
    'old bus',
    'new jeep',
  ].map((title, index) => ({
    id: String(index + 1),
    title,
    description: null,
  }));
  model.answer = (values) => (values.includes('too long') ? 400 : null);

  await listings.run();
  const first = listings.vectors();
  model.embedded.length = 0;
  model.calls.length = 0;
  await listings.run();

  assert.deepEqual(
    first.map(({ id, status, error }) => ({ id, status, error })),
    [
      { id: '1', status: 'computed', error: null },
      { id: '2', status: 'failed', error: 'The model answered 400' },
      { id: '3', status: 'computed', error: null },
      { id: '4', status: 'computed', error: null },
      { id: '5', status: 'computed', error: null },
    ],
  );
  assert.deepEqual(model.calls, [['too long']]);
});

void test.each(
  [
    // A refused API key or model is not tried again.
    [401, 1],
    [403, 1],
    // The AI SDK tries a server failure 3 times, each time with the whole call.
    [500, 3],
  ] as const,
  ([status, calls]) =>
    test(`a call the model answers with ${status} says nothing about its inputs, so it is not split`, async () => {
      await using scratch = await new TemporaryFiles().directory('embedding-');
      const model = new LetterModel('letters-1');
      const listings = listingsImport(scratch.path, () => model);
      listings.host.rows = ['red car', 'blue van', 'old bus'].map(
        (title, index) => ({ id: String(index + 1), title, description: null }),
      );
      model.answer = () => status;

      await listings.run();

      assert.deepEqual(
        model.calls,
        Array.from({ length: calls }, () => ['red car', 'blue van', 'old bus']),
      );
      assert.deepEqual(
        listings.vectors().map(({ status: stored }) => stored),
        ['failed', 'failed', 'failed'],
      );
    }),
);

test(
  'a call the model never answers fails its rows at the limit, and the next batch still runs',
  { timeout: 30_000 },
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('embedding-');
    const model = new LetterModel('letters-1');
    const clock = new HandClock();
    const listings = listingsImport(scratch.path, () => model, clock);
    // 64 rows are one batch, so the 65th goes in the next call.
    listings.host.rows = [
      'hung car',
      ...Array.from(
        { length: 64 },
        (_, index) => `car ${'a'.repeat(index + 1)}`,
      ),
    ].map((title, index) => ({
      id: String(index).padStart(3, '0'),
      title,
      description: null,
    }));
    model.hangs = (values) => values.includes('hung car');

    const run = listings.run();
    await waitFor(() => assert.equal(clock.timers.size, 1), {
      signal: t.signal,
    });
    const ms = [...clock.timers.values()].map((timer) => timer.ms);
    clock.fire();
    await waitFor(() => assert.equal(clock.timers.size, 0), {
      signal: t.signal,
    });
    await run;

    const rows = listings.vectors();
    assert.deepEqual(ms, [120_000]);
    assert.deepEqual(
      new Set(
        rows.slice(0, 64).map(({ status, error }) => `${status}: ${error}`),
      ),
      new Set(['failed: The model did not answer within 120 s.']),
    );
    assert.equal(rows[64]?.status, 'computed');
    assert.equal(clock.timers.size, 0);
  },
);

test('a batch of 2 sends the model calls of at most 2 texts, and every listing gets its vector', async () => {
  await using scratch = await new TemporaryFiles().directory('embedding-');
  const model = new LetterModel('letters-1');
  const listings = listingsImport(
    scratch.path,
    () => model,
    globalThis,
    () => 26,
    2,
  );
  const titles = ['red car', 'blue van', 'old bus', 'new cab', 'big rig'];
  listings.host.rows = titles.map((title, index) => ({
    id: String(index + 1),
    title,
    description: null,
  }));

  await listings.run();

  assert.deepEqual(
    model.calls.map((values) => values.length),
    [2, 2, 1],
  );
  assert.deepEqual(
    listings.vectors().map(({ status, vector }) => ({ status, vector })),
    titles.map((title) => ({
      status: 'computed',
      vector: unit(letters(title)),
    })),
  );
});

void test.each([0, -1, 1.5], (batch) =>
  test(`a batch of ${batch} is refused when the rule is made, naming the option and the value`, () => {
    assert.throws(
      () =>
        new Embedding({
          model: new LetterModel('letters-1'),
          dimensions: 26,
          clock: globalThis,
          key: 'id',
          fields: ['title'],
          batch,
        }),
      new RangeError(`batch is an integer of 1 or more, not ${batch}.`),
    );
  }),
);

test(
  'a stop during a call the model never answers fails no row, and the next run computes them',
  { timeout: 30_000 },
  async (t) => {
    await using scratch = await new TemporaryFiles().directory('embedding-');
    const model = new LetterModel('letters-1');
    const clock = new HandClock();
    const listings = listingsImport(scratch.path, () => model, clock);
    listings.host.rows = [{ id: '1', title: 'red car', description: null }];
    model.hangs = () => true;
    const controller = new AbortController();

    const run = listings.run({ signal: controller.signal });
    await waitFor(() => assert.equal(clock.timers.size, 1), {
      signal: t.signal,
    });
    controller.abort();
    await run.catch(() => {});
    const stopped = clock.timers.size;
    const failed = listings
      .vectors()
      .filter(({ status }) => status === 'failed');
    model.hangs = () => false;
    await listings.run();

    assert.equal(stopped, 0);
    assert.deepEqual(failed, []);
    assert.deepEqual(
      listings.vectors().map(({ status }) => status),
      ['computed'],
    );
  },
);
