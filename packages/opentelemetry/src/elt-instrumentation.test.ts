// Copied from elt-instrumentation-active-pass.test.ts: connection, and Rows,
// here with a key and incremental reads, and with no change signal and no ask.
// Mirror every fix in each copy and name the files in the commit
// (agent-backlog #7146).
import assert from 'node:assert/strict';
import { test } from 'node:test';

import { SeverityNumber, SpanStatusCode } from '@opentelemetry/api';
import { registerInstrumentations } from '@opentelemetry/instrumentation';
import {
  InMemoryLogRecordExporter,
  LoggerProvider,
  SimpleLogRecordProcessor,
} from '@opentelemetry/sdk-logs';
import {
  AggregationTemporality,
  InMemoryMetricExporter,
  MeterProvider,
  type MetricData,
  PeriodicExportingMetricReader,
} from '@opentelemetry/sdk-metrics';
import {
  InMemorySpanExporter,
  type ReadableSpan,
  SimpleSpanProcessor,
  TracerProvider,
} from '@opentelemetry/sdk-trace';
import { Sqlite } from '@testrig/sqlite';
import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';

import {
  Catalog,
  Connection,
  Copy,
  type FailureType,
  PassFinished,
  Pipeline,
  PipelineError,
  Source,
  type SourceMessage,
  Stream,
  type Upstream,
  passChannels,
} from '@eltjs/elt';
import {
  SQLiteDestination,
  SQLiteSyncHistory,
  warehouse,
} from '@eltjs/elt-sqlite';

import manifest from '../package.json' with { type: 'json' };
import { EltInstrumentation } from './elt-instrumentation.ts';

// The SDK that a host installs, with in-memory exporters in place of OTLP,
// as OpenTelemetry's own tests read what an instrumentation made.
// registerInstrumentations is what NodeSDK.start calls.
//
// elt's channels are process-wide and the tests of this file run at the same
// time, so the instrumentation of each test hears the passes of every test.
// A test reads the traces and the points of its own connection, which no other
// test names, as a backend's query filters them.
// Its monotonic clock stands still, so a pass takes no time unless a test moves it.
function install(performance = { now: () => 0 }) {
  const exported = new InMemorySpanExporter();
  const tracerProvider = new TracerProvider({
    spanProcessors: [new SimpleSpanProcessor({ exporter: exported })],
  });
  const points = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
  // Read on demand only: the interval never passes in a test.
  const reader = new PeriodicExportingMetricReader({
    exporter: points,
    exportIntervalMillis: 3_600_000,
  });
  const meterProvider = new MeterProvider({ readers: [reader] });
  const logged = new InMemoryLogRecordExporter();
  const loggerProvider = new LoggerProvider({
    processors: [new SimpleLogRecordProcessor({ exporter: logged })],
  });
  const traces = (mine: (span: ReadableSpan) => boolean) =>
    new Set(
      exported
        .getFinishedSpans()
        .filter(mine)
        .map((span) => span.spanContext().traceId),
    );
  const instrumentation = new EltInstrumentation({ Date, performance });
  const unregister = registerInstrumentations({
    instrumentations: [instrumentation],
    tracerProvider,
    meterProvider,
    loggerProvider,
  });
  return {
    instrumentation,
    spans: (mine: (span: ReadableSpan) => boolean) => {
      const ids = traces(mine);
      return exported
        .getFinishedSpans()
        .filter((span) => ids.has(span.spanContext().traceId));
    },
    // The metrics as the reader collects them now.
    metrics: async () => {
      await reader.forceFlush();
      return (
        points
          .getMetrics()
          .at(-1)
          ?.scopeMetrics.flatMap((scope) => scope.metrics) ?? []
      );
    },
    records: (mine: (span: ReadableSpan) => boolean) => {
      const ids = traces(mine);
      return logged
        .getFinishedLogRecords()
        .filter(
          ({ spanContext }) =>
            spanContext !== undefined && ids.has(spanContext.traceId),
        );
    },
    async [Symbol.asyncDispose]() {
      unregister();
      await Promise.all([
        tracerProvider.shutdown(),
        meterProvider.shutdown(),
        loggerProvider.shutdown(),
      ]);
    },
  };
}

// A source of one stream of one row; read runs inside the pass.
class Rows extends Source {
  readonly identity = 'rows';
  readonly rows = new Stream({
    name: 'rows',
    jsonSchema: {
      type: 'object',
      description: 'One row.',
      properties: { id: { type: 'string', description: 'Its name.' } },
    },
    primaryKey: ['id'],
    supportedSyncModes: ['full_refresh', 'incremental'],
    sourceDefinedCursor: true,
  });
  protected readonly catalog = new Catalog([this.rows]);
  readonly #read: () => Promise<void>;

  constructor(read: () => Promise<void>) {
    super();
    this.#read = read;
  }

  protected override async open(): Promise<AsyncDisposable> {
    return new AsyncDisposableStack();
  }

  override coverage() {
    return { description: 'every row', selection: {} };
  }

  override async upstream(): Promise<Upstream> {
    return { kind: 'live' };
  }

  override changeSignals() {
    return [];
  }

  protected override async *extract(): AsyncIterable<SourceMessage> {
    await this.#read();
    yield { stream: 'rows', data: { id: 'one' } };
  }
}

// Rows whose every error is of one failure type.
class FailingRows extends Rows {
  readonly #type: FailureType;

  constructor(type: FailureType, error: Error) {
    super(async () => {
      throw error;
    });
    this.#type = type;
  }

  override failureType() {
    return this.#type;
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

// Each metric's points as a dashboard reads them: attributes and value.
function values(metrics: readonly MetricData[]) {
  return metrics.map(({ descriptor, dataPoints }) => [
    descriptor.name,
    dataPoints.map(({ attributes, value }) => [attributes, value]),
  ]);
}

// Marks the traces of the connection's passes.
function of(connection: string) {
  return ({ attributes }: ReadableSpan) =>
    attributes['elt.connection'] === connection;
}

function named(spans: readonly ReadableSpan[], name: string) {
  return spans.filter((span) => span.name === name);
}

test('a connection that makes no pass is an error span of the pass and an error record of why', async () => {
  await using telemetry = install();
  await using data = await new Sqlite().database();
  using file = open(data.path);
  warehouse.apply(file, { rows: 'keep' });
  const source = new Rows(async () => {});
  const destination = new SQLiteDestination({ path: data.path });
  // A wiring mistake: an incremental copy with no id, so the connection
  // never reads.
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      new Connection({
        name: 'miswired',
        source,
        destination,
        steps: [
          new Copy(source.rows, destination.table('rows'), {
            syncMode: 'incremental',
            destinationSyncMode: 'append_dedup',
          }),
        ],
      }),
    ],
    admission: new SemaphoreSlim(1),
  });
  const why = 'Incremental copies require a stable id';

  await assert.rejects(pipeline.run(), new TypeError(why));

  const mine = of('miswired');
  const passes = named(telemetry.spans(mine), 'elt.pass');
  assert.deepEqual(
    passes.map(({ attributes, status, duration }) => [
      attributes,
      status.code,
      status.message,
      duration,
    ]),
    // A wiring mistake is not one that the source names as the user's.
    [
      [
        { 'elt.connection': 'miswired', 'elt.failure_type': 'system' },
        SpanStatusCode.ERROR,
        why,
        [0, 0],
      ],
    ],
  );
  const errors = telemetry.records(mine);
  assert.deepEqual(
    errors.map(({ eventName, severityNumber, attributes, spanContext }) => [
      eventName,
      severityNumber,
      attributes['elt.connection'],
      attributes['elt.failure_type'],
      attributes['exception.message'],
      spanContext?.spanId,
    ]),
    [
      [
        'elt.pass.failure',
        SeverityNumber.ERROR,
        'miswired',
        'system',
        why,
        passes[0]?.spanContext().spanId,
      ],
    ],
  );
});

test('disabling exports the span of the pass that is open, and a later run records nothing', async () => {
  await using telemetry = install();
  await using data = await new Sqlite().database();
  // The host stops its SDK while the pass reads.
  const source = new Rows(async () => telemetry.instrumentation.disable());
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('stopped', source, data.path)],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();
  const mine = of('stopped');
  const spans = telemetry.spans(mine);
  const records = telemetry.records(mine).length;
  const points = values(await telemetry.metrics());
  await pipeline.run();

  // A span is exported once it ends.
  assert.deepEqual(
    spans.map(({ name }) => name),
    ['elt.pass'],
  );
  assert.equal(telemetry.spans(mine).length, spans.length);
  assert.equal(telemetry.records(mine).length, records);
  assert.deepEqual(values(await telemetry.metrics()), points);
});

test("a pass's start and end are records in the trace of its span, and the end gives its duration and what each copy committed", async () => {
  let now = 0;
  await using telemetry = install({ now: () => now });
  await using data = await new Sqlite().database();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      connection(
        'told',
        new Rows(async () => {
          now += 1500;
        }),
        data.path,
      ),
    ],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();

  const [pass] = named(telemetry.spans(of('told')), 'elt.pass');
  const ids = [pass?.spanContext().traceId, pass?.spanContext().spanId];
  const ended = {
    'elt.connection': 'told',
    'elt.pass.status': 'succeeded',
    'elt.pass.duration': 1.5,
    'elt.pass.records.committed': 1,
    'elt.pass.copies': [
      { stream: 'rows', status: 'complete', committed: 1, deleted: 0 },
    ],
  };
  assert.deepEqual(
    telemetry
      .records(of('told'))
      .map(({ eventName, severityText, body, attributes, spanContext }) => [
        eventName,
        severityText,
        body,
        attributes,
        spanContext?.traceId,
        spanContext?.spanId,
      ]),
    [
      [
        'elt.pass.start',
        'INFO',
        'Connection told began a pass',
        { 'elt.connection': 'told' },
        ...ids,
      ],
      [
        'elt.pass.finish',
        'INFO',
        'Connection told ended its pass: succeeded',
        ended,
        ...ids,
      ],
    ],
  );
  assert.deepEqual(pass?.attributes, ended);
});

test('a pass whose copy failed for a config or a system reason ends with an ERROR record of the copy and why, and its span is an error', async () => {
  await using telemetry = install();
  await using refused = await new Sqlite().database();
  await using broken = await new Sqlite().database();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [
      connection(
        'refused',
        new FailingRows('config', new Error('the access was refused')),
        refused.path,
      ),
      connection(
        'broken',
        new FailingRows('system', new Error('the store broke')),
        broken.path,
      ),
    ],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run(), PipelineError);

  const heard = (name: string) => {
    const [pass] = named(telemetry.spans(of(name)), 'elt.pass');
    return {
      records: telemetry
        .records(of(name))
        .filter(({ eventName }) => eventName === 'elt.pass.finish')
        .map(({ severityNumber, severityText, body, attributes }) => ({
          severityNumber,
          severityText,
          body,
          attributes,
        })),
      status: pass?.status,
      attributes: pass?.attributes,
    };
  };
  const failed = (name: string, type: FailureType, why: string) => {
    const message = `The following copies did not load completely: rows: ${why}`;
    const attributes = {
      'elt.connection': name,
      'elt.pass.status': 'failed',
      'elt.pass.duration': 0,
      'elt.pass.records.committed': 0,
      'elt.pass.copies': [
        { stream: 'rows', status: 'incomplete', committed: 0, deleted: 0 },
      ],
      'elt.failure_type': type,
    };
    return {
      records: [
        {
          severityNumber: SeverityNumber.ERROR,
          severityText: 'ERROR',
          body: `Connection ${name} ended its pass: failed. ${message}`,
          attributes,
        },
      ],
      status: { code: SpanStatusCode.ERROR, message },
      attributes,
    };
  };
  assert.deepEqual(
    [heard('refused'), heard('broken')],
    [
      failed('refused', 'config', 'the access was refused'),
      failed('broken', 'system', 'the store broke'),
    ],
  );
});

test('a pass whose copy failed for a transient reason ends with a WARN record, and its span is an error', async () => {
  await using telemetry = install();
  await using data = await new Sqlite().database();
  const source = new FailingRows('transient', new Error('the link was lost'));
  const flaky = connection('flaky', source, data.path);
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [flaky],
    admission: new SemaphoreSlim(1),
  });
  // Stops the run once its first pass ended, so it waits for no retry.
  const controller = new AbortController();
  const stop = (message: unknown) => {
    if (message instanceof PassFinished && message.connection === flaky)
      controller.abort();
  };
  passChannels.finish.subscribe(stop);

  try {
    await assert.rejects(pipeline.run({ signal: controller.signal }), {
      name: 'AbortError',
    });
  } finally {
    passChannels.finish.unsubscribe(stop);
  }

  assert.deepEqual(
    telemetry
      .records(of('flaky'))
      .filter(({ eventName }) => eventName === 'elt.pass.finish')
      .map(({ severityNumber, severityText, attributes }) => [
        severityNumber,
        severityText,
        attributes['elt.pass.status'],
        attributes['elt.failure_type'],
      ]),
    [[SeverityNumber.WARN, 'WARN', 'failed', 'transient']],
  );
  assert.deepEqual(
    named(telemetry.spans(of('flaky')), 'elt.pass').map(
      ({ status }) => status.code,
    ),
    [SpanStatusCode.ERROR],
  );
});

test('a pass that is stopped on request ends with an INFO record, and its span is no error', async () => {
  await using telemetry = install();
  await using data = await new Sqlite().database();
  const controller = new AbortController();
  const source = new Rows(async () => controller.abort());
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('cancelled', source, data.path)],
    admission: new SemaphoreSlim(1),
  });

  await assert.rejects(pipeline.run({ signal: controller.signal }), {
    name: 'AbortError',
  });

  const ended = {
    'elt.connection': 'cancelled',
    'elt.pass.status': 'cancelled',
    'elt.pass.duration': 0,
    'elt.pass.records.committed': 0,
    'elt.pass.copies': [
      { stream: 'rows', status: 'incomplete', committed: 0, deleted: 0 },
    ],
  };
  assert.deepEqual(
    telemetry
      .records(of('cancelled'))
      .filter(({ eventName }) => eventName === 'elt.pass.finish')
      .map(({ severityText, attributes }) => [severityText, attributes]),
    [['INFO', ended]],
  );
  assert.deepEqual(
    named(telemetry.spans(of('cancelled')), 'elt.pass').map(
      ({ status, attributes }) => [status.code, attributes],
    ),
    [[SpanStatusCode.UNSET, ended]],
  );
});

test("each copy's committed records are counted, a second pass adding only its own", async () => {
  await using telemetry = install();
  await using data = await new Sqlite().database();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('counted', new Rows(async () => {}), data.path)],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();
  await pipeline.run();

  const committed = (await telemetry.metrics()).find(
    ({ descriptor }) => descriptor.name === 'elt.copy.records.committed',
  );
  assert.deepEqual(
    committed?.dataPoints
      .filter(({ attributes }) => attributes['elt.connection'] === 'counted')
      .map(({ attributes, value }) => [attributes, value]),
    [[{ 'elt.connection': 'counted', 'elt.stream': 'rows' }, 2]],
  );
});

test("a pass's span names the package and its version as its instrumentation scope", async () => {
  await using telemetry = install();
  await using data = await new Sqlite().database();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('scoped', new Rows(async () => {}), data.path)],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();

  assert.deepEqual(
    named(telemetry.spans(of('scoped')), 'elt.pass').map(
      ({ instrumentationScope: { name, version } }) => ({ name, version }),
    ),
    [{ name: manifest.name, version: manifest.version }],
  );
});
