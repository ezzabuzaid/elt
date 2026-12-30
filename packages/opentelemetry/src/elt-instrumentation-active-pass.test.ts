// The global context manager and elt's channels are process-wide, and the
// tests of a file run at the same time (@zukhruf/nx ADR 0026), so this file
// installs one SDK, as a host does, and each test reads the spans of its own
// connections, which no other test names.
//
// Copied from web-instrumentation.test.ts of @eltjs/web-opentelemetry: withWarehouse, barrier and
// parentOf. Mirror every fix in each copy and name the files in the commit
// (agent-backlog #7146).
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setImmediate } from 'node:timers/promises';

import {
  SeverityNumber,
  SpanStatusCode,
  context,
  trace,
} from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { registerInstrumentations } from '@opentelemetry/instrumentation';
import {
  InMemoryLogRecordExporter,
  LoggerProvider,
  SimpleLogRecordProcessor,
} from '@opentelemetry/sdk-logs';
import {
  InMemorySpanExporter,
  type ReadableSpan,
  SimpleSpanProcessor,
  TracerProvider,
} from '@opentelemetry/sdk-trace';
import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';
import { Sqlite } from '@zukhruf/testing/sqlite';

import {
  Catalog,
  type ChangeSignal,
  Connection,
  Copy,
  DerivedDatasetError,
  type FailureType,
  Gauge,
  Pipeline,
  RefreshFailed,
  Source,
  type SourceMessage,
  Stream,
  type Upstream,
  passChannels,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  View,
  warehouse,
} from '@eltjs/elt-sqlite';

import { EltInstrumentation } from './elt-instrumentation.ts';

const exported = new InMemorySpanExporter();
const tracerProvider = new TracerProvider({
  spanProcessors: [new SimpleSpanProcessor({ exporter: exported })],
});
const logged = new InMemoryLogRecordExporter();
context.setGlobalContextManager(new AsyncLocalStorageContextManager());
registerInstrumentations({
  instrumentations: [new EltInstrumentation(globalThis)],
  tracerProvider,
  loggerProvider: new LoggerProvider({
    processors: [new SimpleLogRecordProcessor({ exporter: logged })],
  }),
});

// Another instrumentation of the host, such as a SQL client's: it names no
// parent, so its span's parent is the span that is active.
const client = tracerProvider.getTracer('sql-client');

function query(connection: string, text: string) {
  client
    .startSpan('query', {
      attributes: { 'elt.connection': connection, 'db.query.text': text },
    })
    .end();
}

function active() {
  return trace.getSpan(context.active());
}

// The spans of the connection's passes and of the queries in them.
function spansOf(...connections: readonly string[]) {
  return exported
    .getFinishedSpans()
    .filter((span) =>
      connections.includes(String(span.attributes['elt.connection'])),
    );
}

function passesOf(...connections: readonly string[]) {
  return spansOf(...connections).filter((span) => span.name === 'elt.pass');
}

function parentOf(span: ReadableSpan, spans: readonly ReadableSpan[]) {
  return spans.find(
    (candidate) =>
      candidate.spanContext().spanId === span.parentSpanContext?.spanId,
  );
}

// Each query with the connection of the pass that is its parent, and whether
// it is in that pass's trace.
function queriesOf(...connections: readonly string[]) {
  const spans = spansOf(...connections);
  return spans
    .filter((span) => span.name === 'query')
    .map((span) => {
      const parent = parentOf(span, spans);
      return {
        connection: span.attributes['elt.connection'],
        text: span.attributes['db.query.text'],
        parent: parent?.name,
        of: parent?.attributes['elt.connection'],
        sameTrace: parent?.spanContext().traceId === span.spanContext().traceId,
      };
    })
    .toSorted((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)));
}

// A store that changed at each check.
class Changing extends Gauge<number> {
  #reads = 0;
  protected override async read(): Promise<number> {
    this.#reads += 1;
    return this.#reads;
  }
}

// A source of one stream of one row. ask runs before the pass publishes its
// start, and read runs inside the pass.
class Rows extends Source {
  readonly identity = 'rows';
  readonly rows = new Stream({
    name: 'rows',
    jsonSchema: {
      type: 'object',
      description: 'One row.',
      properties: { id: { type: 'string', description: 'Its name.' } },
    },
    supportedSyncModes: ['full_refresh'],
  });
  protected readonly catalog = new Catalog([this.rows]);
  readonly #read: () => Promise<void>;
  readonly #ask: () => void;

  constructor(read: () => Promise<void>, ask: () => void = () => {}) {
    super();
    this.#read = read;
    this.#ask = ask;
  }

  protected override async open(): Promise<AsyncDisposable> {
    return new AsyncDisposableStack();
  }

  override coverage() {
    return { description: 'every row', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    this.#ask();
    return { kind: 'live' };
  }

  override changeSignals(streams: readonly Stream[]): Iterable<ChangeSignal> {
    return [{ gauge: new Changing(), streams, interval: 5, timeout: 1000 }];
  }

  protected override async *extract(): AsyncIterable<SourceMessage> {
    await this.#read();
    yield { stream: 'rows', data: { id: 'one' } };
  }
}

function connection(name: string, source: Rows, database: string) {
  using file = open(database);
  warehouse.apply(file, { rows: 'keep' });
  const destination = new SQLiteDestination({ path: database });
  return new Connection({
    name,
    source,
    destination,
    steps: [new Copy(source.rows, destination.table('rows'))],
  });
}

// Holds each caller until count callers wait.
function barrier(count: number) {
  const { promise, resolve }: PromiseWithResolvers<void> =
    Promise.withResolvers();
  let waiting = 0;
  return () => {
    waiting++;
    if (waiting === count) resolve();
    return promise;
  };
}

test('a span that another instrumentation starts in a pass, before and after an await, is a child of the span of the pass', async () => {
  await using database = await new Sqlite().database();
  const source = new Rows(async () => {
    query('inner', 'before');
    await setImmediate();
    query('inner', 'after');
  });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('inner', source, database.path)],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();

  assert.deepEqual(
    queriesOf('inner'),
    ['after', 'before'].map((text) => ({
      connection: 'inner',
      text,
      parent: 'elt.pass',
      of: 'inner',
      sameTrace: true,
    })),
  );
});

test('a span started in one of two passes that run at the same time is a child of the span of its own pass', async () => {
  await using east = await new Sqlite().database();
  await using west = await new Sqlite().database();
  // Each read waits for the other, so both passes are in flight at once.
  const both = barrier(2);
  const reading = (name: string) =>
    new Rows(async () => {
      query(name, 'before');
      await both();
      query(name, 'after');
    });
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      connection('east', reading('east'), east.path),
      connection('west', reading('west'), west.path),
    ],
    admission: new SemaphoreSlim(2),
  });

  await pipeline.run();

  assert.deepEqual(
    queriesOf('east', 'west'),
    ['east', 'west'].flatMap((name) =>
      ['after', 'before'].map((text) => ({
        connection: name,
        text,
        parent: 'elt.pass',
        of: name,
        sameTrace: true,
      })),
    ),
  );
});

test('the caller of a run has no active span once run() returned its promise, and none after the run', async () => {
  await using database = await new Sqlite().database();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      connection('called', new Rows(async () => {}), database.path),
    ],
    admission: new SemaphoreSlim(1),
  });

  const running = pipeline.run();
  const returned = active();
  await running;
  const settled = active();

  assert.equal(passesOf('called').length, 1);
  assert.equal(returned, undefined);
  assert.equal(settled, undefined);
});

test('each of two runs one after another makes a root span, and begins with no active span', async () => {
  await using database = await new Sqlite().database();
  const asked: unknown[] = [];
  const source = new Rows(
    async () => {},
    () => {
      asked.push(active());
    },
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('repeated', source, database.path)],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();
  await pipeline.run();

  assert.deepEqual(
    passesOf('repeated').map((span) => span.parentSpanContext),
    [undefined, undefined],
  );
  assert.deepEqual(asked, [undefined, undefined]);
});

test('each pass of a watch makes a root span, and the host has no active span at any event', async () => {
  await using database = await new Sqlite().database();
  const asked: unknown[] = [];
  const source = new Rows(
    async () => {},
    () => {
      asked.push(active());
    },
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('watched', source, database.path)],
    admission: new SemaphoreSlim(1),
  });
  const controller = new AbortController();
  const events: unknown[] = [];

  for await (const _ of pipeline.watch({ signal: controller.signal })) {
    events.push(active());
    if (events.length === 4) controller.abort();
  }
  const ended = active();

  const passes = passesOf('watched');
  assert.ok(passes.length >= 3, `the watch made ${passes.length} passes`);
  assert.deepEqual(
    passes.filter((span) => span.parentSpanContext !== undefined),
    [],
  );
  assert.deepEqual(events, [undefined, undefined, undefined, undefined]);
  assert.deepEqual(
    asked.filter((span) => span !== undefined),
    [],
  );
  assert.equal(ended, undefined);
});

test('a pass whose copy fails ends its span as an error, and leaves no active span to the caller or to the next pass', async () => {
  await using database = await new Sqlite().database();
  const asked: unknown[] = [];
  const reads = [
    async () => {
      throw new Error('the store broke');
    },
    async () => {},
  ];
  const source = new Rows(
    async () => reads.shift()?.(),
    () => {
      asked.push(active());
    },
  );
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('failing', source, database.path)],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), /the store broke/);
  const failed = active();
  await pipeline.run();

  assert.equal(failed, undefined);
  assert.deepEqual(asked, [undefined, undefined]);
  assert.deepEqual(
    passesOf('failing').map((span) => [
      span.status.code,
      span.parentSpanContext,
    ]),
    [
      [SpanStatusCode.ERROR, undefined],
      [SpanStatusCode.UNSET, undefined],
    ],
  );
});

test('a pass that throws ends its span as an error, and leaves no active span to the caller or to the next pass', async () => {
  await using database = await new Sqlite().database();
  const asked: unknown[] = [];
  // An upstream that cannot tell, whose failure type cannot be told either,
  // throws out of the pass.
  const source = new (class extends Rows {
    override async upstream(): Promise<Upstream> {
      asked.push(active());
      if (asked.length === 1) throw new Error('the store is away');
      return { kind: 'live' };
    }
    override failureType(): never {
      throw new Error('no failure type');
    }
  })(async () => {});
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('throwing', source, database.path)],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), /no failure type/);
  const thrown = active();
  await pipeline.run();

  assert.equal(thrown, undefined);
  assert.deepEqual(asked, [undefined, undefined]);
  assert.deepEqual(
    passesOf('throwing').map((span) => [
      span.status.code,
      span.parentSpanContext,
    ]),
    [
      [SpanStatusCode.ERROR, undefined],
      [SpanStatusCode.UNSET, undefined],
    ],
  );
});

test("the history's record is finished in the span of the pass, and released after it", async () => {
  await using database = await new Sqlite().database();
  const seen: [string, string | undefined][] = [];
  const see = (step: string) =>
    seen.push([step, active()?.spanContext().spanId]);
  class Watched extends SQLiteSyncHistory {
    override async begin(...pass: Parameters<SQLiteSyncHistory['begin']>) {
      see('begin');
      const record = await super.begin(...pass);
      return {
        finish: async (...end: Parameters<typeof record.finish>) => {
          see('finish');
          await record.finish(...end);
        },
        fail: async (...end: Parameters<typeof record.fail>) =>
          record.fail(...end),
        [Symbol.asyncDispose]: async () => {
          see('release');
          await record[Symbol.asyncDispose]();
        },
      };
    }
  }
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new Watched(),
    connections: [
      connection('released', new Rows(async () => {}), database.path),
    ],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();

  const pass = passesOf('released')[0]?.spanContext().spanId;
  assert.notEqual(pass, undefined);
  assert.deepEqual(seen, [
    ['begin', undefined],
    ['finish', pass],
    ['release', pass],
  ]);
});

// What a view needs over a table that no file has, so every refresh fails.
function overNothing(name: string, database: string) {
  return {
    into: new SQLiteDestination({ path: database }),
    name,
    description: 'A view of nothing.',
    columns: { id: 'Its name.' },
    sql: 'SELECT id FROM missing',
  };
}

// The records of the dataset's failures.
function failures(dataset: string) {
  return logged
    .getFinishedLogRecords()
    .filter(({ attributes }) => attributes['elt.dataset'] === dataset);
}

test('a derived dataset that every refresh of a run fails is one ERROR record, in the trace of the pass whose commit asked for the refresh', async () => {
  await using database = await new Sqlite().database();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('feeds', new Rows(async () => {}), database.path)],
    derived: [new View(overNothing('broken_view', database.path))],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), DerivedDatasetError);

  assert.deepEqual(
    failures('broken_view').map(
      ({ eventName, severityNumber, body, attributes, spanContext }) => [
        eventName,
        severityNumber,
        body,
        attributes['elt.failure_type'],
        attributes['exception.message'],
        spanContext?.traceId,
      ],
    ),
    [
      [
        'elt.refresh.failure',
        SeverityNumber.ERROR,
        'Derived dataset broken_view did not refresh: no such table: missing',
        'system',
        'no such table: missing',
        passesOf('feeds')[0]?.spanContext().traceId,
      ],
    ],
  );
});

test('a derived dataset that fails for a transient reason is a WARN record', async () => {
  class LockedView extends View {
    override failureType(): FailureType {
      return 'transient';
    }
  }
  await using database = await new Sqlite().database();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('locks', new Rows(async () => {}), database.path)],
    derived: [new LockedView(overNothing('locked_view', database.path))],
    admission: new SemaphoreSlim(1),
  });
  // Stops the run at the failure, so it waits for no retry.
  const controller = new AbortController();
  const stop = (message: unknown) => {
    if (message instanceof RefreshFailed && message.dataset === 'locked_view')
      controller.abort();
  };
  passChannels.refreshFailure.subscribe(stop);

  try {
    await assert.rejects(
      pipeline.run({ signal: controller.signal }),
      DerivedDatasetError,
    );
  } finally {
    passChannels.refreshFailure.unsubscribe(stop);
  }

  assert.deepEqual(
    failures('locked_view').map(({ severityNumber, attributes }) => [
      severityNumber,
      attributes['elt.failure_type'],
    ]),
    [[SeverityNumber.WARN, 'transient']],
  );
});
