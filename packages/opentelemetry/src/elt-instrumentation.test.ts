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
import { SemaphoreSlim } from '@zukhruf/async';
import { open } from '@zukhruf/sqlite-open';
import { Sqlite } from '@zukhruf/testing/sqlite';

import {
  Catalog,
  Connection,
  Copy,
  Pipeline,
  Source,
  type SourceMessage,
  Stream,
  type Upstream,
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
function install() {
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
  const instrumentation = new EltInstrumentation(globalThis);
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
  const errors = telemetry
    .records(mine)
    .filter(({ severityText }) => severityText === 'ERROR');
  assert.deepEqual(
    errors.map(({ severityNumber, attributes, spanContext }) => [
      severityNumber,
      attributes['elt.connection'],
      attributes['elt.failure_type'],
      attributes['exception.message'],
      spanContext?.spanId,
    ]),
    [
      [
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

test("a pass's start and end are records in the trace of its span", async () => {
  await using telemetry = install();
  await using data = await new Sqlite().database();
  const pipeline = new Pipeline({
    clock: globalThis,
    history: new SQLiteSyncHistory(),
    connections: [connection('told', new Rows(async () => {}), data.path)],
    admission: new SemaphoreSlim(1),
  });

  await pipeline.run();

  const [pass] = named(telemetry.spans(of('told')), 'elt.pass');
  const record = [
    'INFO',
    { 'elt.connection': 'told' },
    pass?.spanContext().traceId,
    pass?.spanContext().spanId,
  ];
  assert.deepEqual(
    telemetry
      .records(of('told'))
      .map(({ severityText, attributes, spanContext }) => [
        severityText,
        attributes,
        spanContext?.traceId,
        spanContext?.spanId,
      ]),
    [record, record],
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
