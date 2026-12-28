import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SpanStatusCode, context, trace } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import {
  InMemorySpanExporter,
  SimpleSpanProcessor,
  TracerProvider,
} from '@opentelemetry/sdk-trace';
import { SemaphoreSlim } from '@zukhruf/async';
import { CheckpointStore } from '@zukhruf/checkpoint';
import { SqliteDatabase } from '@zukhruf/database/sqlite';
import { open } from '@zukhruf/sqlite-open';

import {
  Connection,
  Copy,
  type CopyConfiguration,
  Destination,
  type FailureType,
  IterableSource,
  type LineageStore,
  type Load,
  PassFailed,
  Pipeline,
  PipelineError,
  type RecordedPass,
  SyncHistory,
  Target,
  Writer,
  passChannels,
} from './index.ts';

// A process registers one provider and one context manager, as a host does,
// and the tests of this file run at once: each reads the spans of its own connections.
const exported = new InMemorySpanExporter();
trace.setGlobalTracerProvider(
  new TracerProvider({
    spanProcessors: [new SimpleSpanProcessor({ exporter: exported })],
  }),
);
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());

function passSpans(connection: string) {
  return exported
    .getFinishedSpans()
    .filter(
      ({ name, attributes }) =>
        name === 'elt.pass' && attributes['elt.connection'] === connection,
    );
}

class Relation extends Target {
  readonly name = 'rows';
}

class DiscardingWriter extends Writer<'sqlite'> {
  override async clear(): Promise<void> {}
}

// Takes every row and keeps none.
class DiscardingDestination extends Destination<Relation, 'sqlite'> {
  readonly supportedDestinationSyncModes = ['overwrite', 'append'] as const;
  readonly #checkpoints = new CheckpointStore(
    new SqliteDatabase(open(':memory:')),
  );

  override location(target: Relation): string {
    return target.name;
  }

  override createWriter(configuration: CopyConfiguration): DiscardingWriter {
    return new DiscardingWriter(configuration.stream);
  }

  override async load(): Promise<Load<Relation, 'sqlite'>> {
    return {
      checkpoints: this.#checkpoints,
      prepare: async () => ({
        fresh: false,
        reloading: false,
        values: async function* () {},
        apply: async () => {},
        complete: async () => {},
        commit: async () => {},
        discard: async () => {},
        [Symbol.asyncDispose]: async () => {},
      }),
      [Symbol.asyncDispose]: async () => {},
    };
  }

  override async checkpoints() {
    return {
      store: this.#checkpoints,
      [Symbol.asyncDispose]: async () => {},
    };
  }

  lineage(): LineageStore {
    throw new Error('unexpected lineage');
  }

  override failureType(): FailureType {
    return 'system';
  }
}

// A history that keeps nothing; a test overrides what its history refuses.
class ForgetfulHistory extends SyncHistory<Relation> {
  override async install(): Promise<void> {}

  protected override async recordChecks(): Promise<void> {}

  override async begin(): Promise<RecordedPass<Relation>> {
    return {
      finish: async () => {},
      fail: async () => {},
      [Symbol.asyncDispose]: async () => {},
    };
  }

  override failureType(): FailureType {
    return 'system';
  }
}

type Rows = () => Iterable<{ id: string }> | AsyncIterable<{ id: string }>;

const row = {
  type: 'object',
  description: 'A row.',
  properties: { id: { type: 'string', description: 'Row id.' } },
  required: ['id'],
} as const;

class RowSource extends IterableSource<{ rows: typeof row }> {
  constructor(snapshot: Rows) {
    super({
      identity: 'rows',
      streams: {
        rows: {
          description: 'The rows of the test.',
          jsonSchema: row,
          primaryKey: ['id'],
          snapshot,
        },
      },
    });
  }
}

function connection(name: string, source: RowSource) {
  return new Connection({
    name,
    source,
    destination: new DiscardingDestination(),
    steps: [
      new Copy({ name: 'rows' }, new Relation(), {
        id: `${name}:rows`,
        syncMode: 'full_refresh',
        destinationSyncMode: 'overwrite',
      }),
    ],
  });
}

function pipeline(
  connections: readonly Connection<Relation>[],
  history: SyncHistory<Relation> = new ForgetfulHistory(),
) {
  return new Pipeline({
    clock: globalThis,
    history,
    connections,
    admission: new SemaphoreSlim(connections.length),
  });
}

test('a pass is one root span that names its connection, and its caller has no active span after it', async () => {
  const loading = pipeline([
    connection('loaded', new RowSource(() => [{ id: '1' }])),
  ]);

  await loading.run();
  const after = trace.getSpan(context.active());

  assert.deepEqual(
    passSpans('loaded').map(({ attributes, status, parentSpanContext }) => [
      attributes,
      status,
      parentSpanContext,
    ]),
    [
      [
        { 'elt.connection': 'loaded' },
        { code: SpanStatusCode.UNSET },
        undefined,
      ],
    ],
  );
  assert.equal(after, undefined);
});

test("a span that another tracer starts in a source's read is a child of its own pass's span when two passes run at once, and their caller has no active span", async () => {
  // Another instrumentation, such as a SQL client's, names no parent.
  const other = trace.getTracer('other');
  // Each read waits until both passes read.
  const both: PromiseWithResolvers<void> = Promise.withResolvers();
  let reading = 0;
  const source = (name: string) =>
    new RowSource(async function* () {
      other.startSpan(`${name} query`).end();
      reading += 1;
      if (reading === 2) both.resolve();
      await both.promise;
      other.startSpan(`${name} query`).end();
      yield { id: '1' };
    });
  const loading = pipeline([
    connection('north', source('north')),
    connection('south', source('south')),
  ]);

  const running = loading.run();
  await both.promise;
  const during = trace.getSpan(context.active());
  await running;

  const parents = (query: string) =>
    exported
      .getFinishedSpans()
      .filter(({ name }) => name === query)
      .map((span) => [
        span.spanContext().traceId,
        span.parentSpanContext?.spanId,
      ]);
  const [north] = passSpans('north');
  const [south] = passSpans('south');
  assert.ok(north);
  assert.ok(south);
  const northern = [north.spanContext().traceId, north.spanContext().spanId];
  const southern = [south.spanContext().traceId, south.spanContext().spanId];
  assert.notDeepEqual(northern, southern);
  assert.deepEqual(parents('north query'), [northern, northern]);
  assert.deepEqual(parents('south query'), [southern, southern]);
  assert.equal(during, undefined);
});

test('a pass whose copy failed is an error span that names the copy', async () => {
  const loading = pipeline([
    connection(
      'failed',
      new RowSource(() => {
        throw new Error('the store is busy');
      }),
    ),
  ]);

  await assert.rejects(loading.run(), PipelineError);

  assert.deepEqual(
    passSpans('failed').map(({ attributes, status }) => [attributes, status]),
    [
      [
        { 'elt.connection': 'failed' },
        {
          code: SpanStatusCode.ERROR,
          message: 'failed:rows did not load completely',
        },
      ],
    ],
  );
});

test('a pass whose start or end the history could not record is an error span with the error of the history and its failure type', async () => {
  class StartRefusing extends ForgetfulHistory {
    override async begin(): Promise<RecordedPass<Relation>> {
      throw new Error('no start');
    }
  }
  class EndRefusing extends ForgetfulHistory {
    override async begin(): Promise<RecordedPass<Relation>> {
      return {
        ...(await super.begin()),
        finish: async () => {
          throw new Error('no end');
        },
      };
    }
  }
  const rows = () => [{ id: '1' }];
  const unstarted = pipeline(
    [connection('unstarted', new RowSource(rows))],
    new StartRefusing(),
  );
  const unended = pipeline(
    [connection('unended', new RowSource(rows))],
    new EndRefusing(),
  );

  await assert.rejects(unstarted.run(), /no start/);
  await assert.rejects(unended.run(), /no end/);

  assert.deepEqual(
    [...passSpans('unstarted'), ...passSpans('unended')].map(
      ({ attributes, status }) => [attributes, status],
    ),
    [
      [
        { 'elt.connection': 'unstarted', 'elt.failure_type': 'system' },
        { code: SpanStatusCode.ERROR, message: 'no start' },
      ],
      [
        { 'elt.connection': 'unended', 'elt.failure_type': 'system' },
        { code: SpanStatusCode.ERROR, message: 'no end' },
      ],
    ],
  );
});

test('a pass that threw is an error span with what it threw and no failure type', async () => {
  class Unclassified extends RowSource {
    override failureType(): FailureType {
      throw new Error('no failure type');
    }
  }
  const loading = pipeline([
    connection(
      'broken',
      new Unclassified(() => {
        throw new Error('the store is busy');
      }),
    ),
  ]);

  await assert.rejects(loading.run(), /no failure type/);

  assert.deepEqual(
    passSpans('broken').map(({ attributes, status }) => [attributes, status]),
    [
      [
        { 'elt.connection': 'broken' },
        { code: SpanStatusCode.ERROR, message: 'no failure type' },
      ],
    ],
  );
});

test('a connection that makes no pass is an error span of no length, active while its failure is published', async () => {
  // A wiring mistake: an incremental copy with no id, so it never reads.
  const miswired = new Connection({
    name: 'miswired',
    source: new RowSource(() => []),
    destination: new DiscardingDestination(),
    steps: [
      new Copy({ name: 'rows' }, new Relation(), {
        syncMode: 'incremental',
        destinationSyncMode: 'append',
      }),
    ],
  });
  const active: (string | undefined)[] = [];
  const hear = (message: unknown) => {
    if (message instanceof PassFailed && message.connection === miswired)
      active.push(trace.getSpan(context.active())?.spanContext().spanId);
  };
  passChannels.failure.subscribe(hear);
  const why = 'Incremental copies require a stable id';

  try {
    await assert.rejects(pipeline([miswired]).run(), new TypeError(why));
  } finally {
    passChannels.failure.unsubscribe(hear);
  }

  const passes = passSpans('miswired');
  assert.deepEqual(
    passes.map(({ attributes, status, duration }) => [
      attributes,
      status,
      duration,
    ]),
    [
      [
        { 'elt.connection': 'miswired', 'elt.failure_type': 'system' },
        { code: SpanStatusCode.ERROR, message: why },
        [0, 0],
      ],
    ],
  );
  assert.deepEqual(
    active,
    passes.map((span) => span.spanContext().spanId),
  );
});
